# StatefulSet 升级 / 撤回演练

一个 Flask 演练页面，模拟「有状态服务升到坏镜像后，值班员撤回本轮升级」：

- 内置 3 个有序 Pod（`payments-2/1/0`），每个序号有独立持久卷 `data-payments-N`；
- 页面选择目标镜像发起升级，按实例回报就绪；
- 可在「拆旧」和「建新」之间暂停，随后继续重建或直接回滚；
- 升级和回滚都按序号**从大到小**（2 → 1 → 0）替换，新 Pod 就绪后才动下一个；
- 回滚**不等待**坏 Pod 就绪，仍在运行的原版 Pod 不重建、继续服务；
- 新 Pod 沿用同序号的卷与样例数据，卷同时只归一个实例；
- 回滚生效后，升级中未建成的 Pod 不能接管卷；被替换 Pod 的迟到就绪回报不会推进重建；
- 页面展示每个 Pod 的实例号、镜像、就绪状态、卷归属和卷中样例数据。

## 快速启动

```bash
docker compose up --build
# 打开 http://localhost:8080
```

卷数据保存在 Compose 命名卷 `volumes`（容器内 `/data/volumes`），容器重启后保留；
页面「重置演练」会清空卷并恢复三个基线实例。

### 不用 Docker 本地运行

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
VOLUME_ROOT=./data/volumes python -m rehearsal.app
# 或生产式启动：gunicorn -w 1 --threads 4 -b 0.0.0.0:8080 rehearsal.wsgi:app
```

环境变量：`STATEFULSET`（默认 `payments`）、`REPLICAS`（默认 `3`）、
`STABLE_IMAGE`（默认 `registry.example.com/payments-api:1.4.2`）、
`VOLUME_ROOT`（默认 `./data/volumes`）、`PORT`（默认 `8080`）。

## 演练剧本（页面操作）

1. 目标镜像填 `registry.example.com/payments-api:1.5.0-rc3`，勾选「在拆旧与建新之间暂停」，开始升级；
2. 页面停在序号 2：旧 Pod 已拆除、卷解绑，此时可以「继续重建」或直接「撤回本轮升级」；
3. 继续后序号 2 新 Pod 未就绪，点「上报就绪」→ 自动拆序号 1 并在建新前停住；
4. 此时序号 1 是坏镜像且未就绪。点「撤回本轮升级」：回滚立刻撤销序号 1 的坏 Pod、
   释放其卷，并从序号 2 开始倒序回滚；序号 0 的原版 Pod 始终未被触碰；
5. 依次给序号 2、1 的新回滚 Pod 上报就绪，回滚完成。

## 语义边界（与真实 StatefulSet 的对应）

| 真实 StatefulSet（OrderedReady） | 本演练 |
| --- | --- |
| 倒序更新，`Ready` 后才处理下一个序号 | 同 |
| 替换 Pod 前先停旧 Pod、释放 PVC | 先 detach 卷再创建新实例 |
| 回滚仍按倒序逐 Pod 重建 | 同；且回滚不等待坏 Pod 就绪 |
| 未就绪的坏 Pod 阻塞升级 | 回滚直接撤销它，不等就绪 |
| 旧 Pod 的迟到状态不影响新对象 | 就绪上报绑定 Pod UID + rollout id，旧 UID/旧 id 一律 409 |

一个已完成的升级再发起回滚也支持（把所有非基线实例退回去）；重复回滚、无基线回滚、
升级中再发起升级都会被拒绝并返回提示。

## 测试

```bash
PYTHONPATH=. python -m pytest -q
```

覆盖：倒序推进、就绪前不动下一个序号、拆建之间暂停/继续、升级中回滚（不等坏 Pod）、
迟到就绪拒绝、卷数据保留、卷独占不变量、HTTP 层 409 与页面渲染。

## 已知余项

- 单进程内存态控制器（gunicorn 固定 1 worker）；多副本需外置状态存储；
- 「上报就绪」是手动按钮，没有真实容器探针或自动故障注入；
- 卷是 JSON 文件模拟，不涉及真实 PVC/CSI 绑定；
- 无鉴权 / 无审计账户体系，定位是演练环境。
