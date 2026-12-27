import hashlib
import json
import logging
import os
import signal
import threading
from datetime import datetime, timezone

from kubernetes import client, config, watch
from kubernetes.client.rest import ApiException

# 基本環境設定
WATCH_NAMESPACE = os.environ.get("WATCH_NAMESPACE", "reloader-demo")
ENABLE_ANNOTATION = os.environ.get("ENABLE_ANNOTATION", "mini-reloader/enabled")
WATCH_TIMEOUT_SECONDS = int(os.environ.get("WATCH_TIMEOUT_SECONDS", "120"))

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
)
logger = logging.getLogger("mini-reloader")

# 執行緒共用狀態
hash_cache: dict[tuple[str, str], str] = {}
cache_lock = threading.Lock()
active_watchers: dict[str, watch.Watch] = {}
watchers_lock = threading.Lock()
stop_event = threading.Event()


def load_k8s_config() -> None:
    """優先使用叢集內 ServiceAccount，本機除錯時退回 kubeconfig。"""
    try:
        config.load_incluster_config()
        logger.info("已載入 in-cluster Kubernetes 設定（namespace=%s）", WATCH_NAMESPACE)
    except config.ConfigException:
        config.load_kube_config()
        logger.info("已載入本機 kubeconfig 設定（namespace=%s）", WATCH_NAMESPACE)


def compute_hash(kind: str, obj) -> str:
    """僅針對資源內容計算 SHA-256，忽略 metadata 異動且絕不輸出 Secret 內容。"""
    if kind == "ConfigMap":
        payload = {
            "data": obj.data or {},
            "binary_data": obj.binary_data or {},
        }
    else:  # Secret
        payload = {
            "data": obj.data or {},
        }
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def deployment_uses_resource(dep, kind: str, name: str) -> bool:
    """檢查 Deployment 的 Pod Template 是否透過 Volume、envFrom 或 env 參照指定資源。"""
    pod_spec = dep.spec.template.spec if dep.spec and dep.spec.template else None
    if not pod_spec:
        return False

    # 1. 檢查 volumes（含 projected volumes）
    for vol in pod_spec.volumes or []:
        if kind == "ConfigMap":
            if vol.config_map and vol.config_map.name == name:
                return True
            if vol.projected and vol.projected.sources:
                for src in vol.projected.sources:
                    if src.config_map and src.config_map.name == name:
                        return True
        else:  # Secret
            if vol.secret and vol.secret.secret_name == name:
                return True
            if vol.projected and vol.projected.sources:
                for src in vol.projected.sources:
                    if src.secret and src.secret.name == name:
                        return True

    # 2. 檢查 containers 與 init_containers 的 envFrom / env
    all_containers = (pod_spec.containers or []) + (pod_spec.init_containers or [])
    for container in all_containers:
        for env_from in container.env_from or []:
            if kind == "ConfigMap" and env_from.config_map_ref:
                if env_from.config_map_ref.name == name:
                    return True
            if kind == "Secret" and env_from.secret_ref:
                if env_from.secret_ref.name == name:
                    return True

        for env in container.env or []:
            vf = env.value_from
            if not vf:
                continue
            if kind == "ConfigMap" and vf.config_map_key_ref:
                if vf.config_map_key_ref.name == name:
                    return True
            if kind == "Secret" and vf.secret_key_ref:
                if vf.secret_key_ref.name == name:
                    return True

    return False


def emit_reload_event(core_v1: client.CoreV1Api, dep, kind: str, name: str, new_hash: str) -> None:
    """在目標 Deployment 上寫入原生 Kubernetes Event，方便 kubectl describe 查閱。"""
    now = datetime.now(timezone.utc)
    event = client.CoreV1Event(
        api_version="v1",
        kind="Event",
        metadata=client.V1ObjectMeta(
            generate_name=f"{dep.metadata.name}-reload-",
            namespace=WATCH_NAMESPACE,
        ),
        involved_object=client.V1ObjectReference(
            api_version="apps/v1",
            kind="Deployment",
            name=dep.metadata.name,
            namespace=WATCH_NAMESPACE,
            uid=dep.metadata.uid,
        ),
        reason="ConfigReloaded",
        message=f"Triggered rolling update due to {kind}/{name} change (sha256:{new_hash[:12]})",
        type="Normal",
        first_timestamp=now,
        last_timestamp=now,
        count=1,
        source=client.V1EventSource(component="mini-reloader"),
    )
    try:
        core_v1.create_namespaced_event(namespace=WATCH_NAMESPACE, body=event)
    except ApiException as exc:
        logger.warning("寫入 Event 失敗（Deployment=%s）: HTTP %s %s", dep.metadata.name, exc.status, exc.reason)


def trigger_rollout(
    core_v1: client.CoreV1Api,
    apps_v1: client.AppsV1Api,
    kind: str,
    name: str,
    new_hash: str,
) -> None:
    """掃描符合 annotation 條件且參照該資源的 Deployment，Patch 觸發 Rolling Update。"""
    try:
        dep_list = apps_v1.list_namespaced_deployment(namespace=WATCH_NAMESPACE)
    except ApiException as exc:
        logger.error("列出 Deployment 失敗: HTTP %s %s", exc.status, exc.reason)
        return

    timestamp = datetime.now(timezone.utc).isoformat()
    matched_count = 0

    for dep in dep_list.items:
        dep_name = dep.metadata.name
        annotations = dep.metadata.annotations or {}
        if annotations.get(ENABLE_ANNOTATION, "").strip().lower() != "true":
            continue
        if not deployment_uses_resource(dep, kind, name):
            continue

        matched_count += 1
        patch_body = {
            "spec": {
                "template": {
                    "metadata": {
                        "annotations": {
                            "mini-reloader/last-change-resource": f"{kind}/{name}",
                            "mini-reloader/last-change-hash": new_hash[:12],
                            "mini-reloader/restarted-at": timestamp,
                        }
                    }
                }
            }
        }
        try:
            apps_v1.patch_namespaced_deployment(
                name=dep_name,
                namespace=WATCH_NAMESPACE,
                body=patch_body,
            )
            logger.info(
                "已觸發 Rolling Update: Deployment/%s (來源=%s/%s, hash=%s)",
                dep_name,
                kind,
                name,
                new_hash[:12],
            )
            emit_reload_event(core_v1, dep, kind, name, new_hash)
        except ApiException as exc:
            logger.error(
                "Patch Deployment/%s 失敗: HTTP %s %s",
                dep_name,
                exc.status,
                exc.reason,
            )

    if matched_count == 0:
        logger.info("無符合條件（%s=true 且有參照 %s/%s）的 Deployment，略過 Patch", ENABLE_ANNOTATION, kind, name)


def sync_cache(core_v1: client.CoreV1Api, kind: str, trigger_on_diff: bool) -> tuple[str, list[tuple[str, str]]]:
    """完整 List 一次以建立快取並取得最新 resourceVersion。"""
    if kind == "ConfigMap":
        resp = core_v1.list_namespaced_config_map(namespace=WATCH_NAMESPACE)
    else:
        resp = core_v1.list_namespaced_secret(namespace=WATCH_NAMESPACE)

    latest_rv = resp.metadata.resource_version or "0"
    new_entries: dict[tuple[str, str], str] = {}
    changed: list[tuple[str, str]] = []

    for item in resp.items:
        item_name = item.metadata.name
        new_hash = compute_hash(kind, item)
        new_entries[(kind, item_name)] = new_hash

    with cache_lock:
        # 找出內容有變更的項目（僅在斷線重同步時啟用觸發）
        if trigger_on_diff:
            for key, new_hash in new_entries.items():
                old_hash = hash_cache.get(key)
                if old_hash is not None and old_hash != new_hash:
                    changed.append((key[1], new_hash))

        # 移除該 kind 下已不存在的舊快取項目
        stale_keys = [k for k in hash_cache if k[0] == kind and k not in new_entries]
        for k in stale_keys:
            hash_cache.pop(k, None)

        hash_cache.update(new_entries)

    logger.info(
        "已同步 %s 快取：共 %d 筆（resourceVersion=%s）",
        kind,
        len(new_entries),
        latest_rv,
    )
    return latest_rv, changed


def watch_loop(kind: str) -> None:
    """單一資源類型的 Watch 執行緒，內建斷線重連與 HTTP 410 恢復。"""
    core_v1 = client.CoreV1Api()
    apps_v1 = client.AppsV1Api()
    list_fn = (
        core_v1.list_namespaced_config_map
        if kind == "ConfigMap"
        else core_v1.list_namespaced_secret
    )

    resource_version = ""
    while not stop_event.is_set():
        try:
            resource_version, _ = sync_cache(core_v1, kind, trigger_on_diff=False)
            break
        except Exception as exc:
            logger.error("初始化 %s 快取失敗，3 秒後重試: %s", kind, exc)
            stop_event.wait(3)

    logger.info("開始監聽 %s（namespace=%s）", kind, WATCH_NAMESPACE)

    while not stop_event.is_set():
        w = watch.Watch()
        with watchers_lock:
            active_watchers[kind] = w

        try:
            for event in w.stream(
                list_fn,
                namespace=WATCH_NAMESPACE,
                resource_version=resource_version,
                timeout_seconds=WATCH_TIMEOUT_SECONDS,
            ):
                if stop_event.is_set():
                    break

                event_type = event.get("type")
                obj = event.get("object")
                if obj is None:
                    continue

                # 部分情況下 HTTP 410 Gone 會以 ERROR 事件回傳，而非拋出例外
                if event_type == "ERROR":
                    code = getattr(obj, "code", None)
                    if code is None and isinstance(obj, dict):
                        code = obj.get("code")
                    logger.warning("收到 %s Watch ERROR 事件（code=%s），準備重新同步", kind, code)
                    if code == 410:
                        resource_version, changed = sync_cache(core_v1, kind, trigger_on_diff=True)
                        for res_name, res_hash in changed:
                            trigger_rollout(core_v1, apps_v1, kind, res_name, res_hash)
                    break

                if getattr(obj, "metadata", None) and obj.metadata.resource_version:
                    resource_version = obj.metadata.resource_version

                if event_type == "BOOKMARK":
                    continue

                res_name = obj.metadata.name
                key = (kind, res_name)

                if event_type == "DELETED":
                    with cache_lock:
                        hash_cache.pop(key, None)
                    logger.info("[DELETED] %s/%s 已自快取移除", kind, res_name)
                    continue

                new_hash = compute_hash(kind, obj)

                if event_type == "ADDED":
                    with cache_lock:
                        hash_cache[key] = new_hash
                    logger.info("[ADDED] %s/%s（hash=%s），僅記錄快取不重啟", kind, res_name, new_hash[:12])
                    continue

                if event_type == "MODIFIED":
                    with cache_lock:
                        old_hash = hash_cache.get(key)
                        if old_hash == new_hash:
                            logger.info(
                                "[SKIPPED] %s/%s 內容雜湊未變（hash=%s），略過重啟",
                                kind,
                                res_name,
                                new_hash[:12],
                            )
                            continue
                        hash_cache[key] = new_hash

                    logger.info(
                        "[MODIFIED] %s/%s 內容變更（%s -> %s）",
                        kind,
                        res_name,
                        old_hash[:12] if old_hash else "none",
                        new_hash[:12],
                    )
                    trigger_rollout(core_v1, apps_v1, kind, res_name, new_hash)

        except ApiException as exc:
            if stop_event.is_set():
                break
            if exc.status == 410:
                logger.warning("%s Watch resourceVersion 過期 (410)，重新 List 同步", kind)
                try:
                    resource_version, changed = sync_cache(core_v1, kind, trigger_on_diff=True)
                    for res_name, res_hash in changed:
                        trigger_rollout(core_v1, apps_v1, kind, res_name, res_hash)
                except Exception as sync_exc:
                    logger.error("%s 重同步失敗: %s", kind, sync_exc)
                    stop_event.wait(3)
            else:
                logger.error("%s Watch API 錯誤: HTTP %s %s，3 秒後重連", kind, exc.status, exc.reason)
                stop_event.wait(3)
        except Exception as exc:
            if stop_event.is_set():
                break
            logger.error("%s Watch 異常中斷: %s，3 秒後重連", kind, exc)
            stop_event.wait(3)
        finally:
            with watchers_lock:
                active_watchers.pop(kind, None)

    logger.info("%s Watcher 已停止", kind)


def _handle_shutdown(signum, _frame) -> None:
    stop_event.set()


def main() -> None:
    signal.signal(signal.SIGTERM, _handle_shutdown)
    signal.signal(signal.SIGINT, _handle_shutdown)

    load_k8s_config()

    threads = [
        threading.Thread(target=watch_loop, args=("ConfigMap",), name="watch-cm", daemon=True),
        threading.Thread(target=watch_loop, args=("Secret",), name="watch-sec", daemon=True),
    ]
    for t in threads:
        t.start()

    logger.info("Mini Reloader 已啟動，監聽規則：%s=true", ENABLE_ANNOTATION)

    while not stop_event.wait(0.5):
        pass

    logger.info("收到終止訊號，正在關閉 Watch 連線...")
    with watchers_lock:
        for w in list(active_watchers.values()):
            w.stop()

    for t in threads:
        t.join(timeout=5)
    logger.info("Mini Reloader 已安全結束")


if __name__ == "__main__":
    main()
