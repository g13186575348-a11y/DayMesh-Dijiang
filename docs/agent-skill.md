# DayMesh·帝江 — agent CLI

算力串联：多台机器拼成一个脑子（CPU/GPU/ANE/内存池）。旧名算力串联作别名。
统一工程 `~/workspace/daymesh/`（2026-12-15 百版推进新建，此前为散落流水线脚本/SMB 共享池/RPC 分拆，无统一代码库）。

```
python3 daymesh.py --help          全部命令
python3 daymesh.py status --json   节点/容量/已服务/利用率/闲置（只读，不联系节点）
python3 daymesh.py doctor          人读诊断
python3 daymesh.py plan            干跑分配计划
python3 daymesh.py catalog --json  100 轮目录
python3 daymesh.py selftest        本地自检
```

规矩：容量≠使用——闲置如实报 idle，served=0 不得称已借算力；
32B 拆机 RPC 买内存不买速度，日常单机 offload；风扇同步 ±5%；
探活超时 ≥25s。真机流水线（SMB 池 28–40MiB/s、Mac xz、双 GPU 重叠）
读数在 memory，不在本模块内冒充现行状态。
