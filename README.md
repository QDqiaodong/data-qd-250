# Byte-Fair Datagram Egress

多个流共用一个数据报出口时，按分组数轮转会让大分组流得到更多带宽。出口通过 `Egress.enqueue(flow, bytes)` 写入独立的有界 FIFO；`send_next(send)` 以按流配置的字节量子执行 DRR（Deficit Round Robin），一次把一整个数据报交给公共出口。量子不足的流轮转并保留余额，队列清空时归零；发送成功才扣余额和排队字节。示例由真实回环 UDP 接收端核对发出的数据报。

当流达到排队字节上限，拒绝本次入队并保留已有数据。出口返回短写或抛异常时保留报文与该轮发送机会；调用者负责等出口恢复再尝试。发送回调必须全写或不写，且不能重入调度器。调度器保证的是选择与提交到本地出口，不承诺 UDP 端到端投递。基线是单进程、单所有者，不做拥塞协议、路由、限速计时或跨进程协调。

## 批量出口与前缀确认

`send_batch(send_many, max_packets)` 从调用开始时已排队的报文中，按与 `send_next` 完全一致的 DRR 逐包顺序，至多回调一次，交付一个非空 `tuple[bytes, ...]`（`max_packets` 为 1–64 的整数，空队列不回调、返回 `[]`）。回调返回整数 `k`（0 至批长，不收布尔值）表示本地出口按顺序完整接收的前 `k` 包；只有这 `k` 包离队、扣费并释放容量，未确认尾部涉及的轮转、余额、活跃次序一律不提前生效。`k=0`、非法返回（抛 `OSError`）或回调自身抛异常（原样传播）都不改变任何状态。确认仅代表本地出口接收，不代表远端收到。

## 容量预留

`reserve(flow, size)` 为该流预留下一条报文的字节容量并返回票据，只占容量不保存报文；每个流至多一个未结束票据，重复申请抛 `QueueFull`，不同流独立。能立即容纳则票据就绪，否则等待；一旦发送释放出足够真实空位，票据自动就绪且普通入队无法抢占这部分容量。等待期间本流普通入队一律 `QueueFull`；就绪后普通入队只能使用扣除预留后的剩余容量。`enqueue_reserved(ticket, payload)` 要求恰好等长的 `bytes`，成功后票据失效、报文进入本流 FIFO 尾部；未就绪兑换抛 `QueueFull`，长度或类型不符抛 `ValueError` 且不吞票据。`cancel_reservation(ticket)` 只解除预留。`queued_bytes` 始终只统计真实排队字节，不含预留。

### 预留等待

```python
ticket = egress.reserve("A", 4)
if not egress.reservation_ready(ticket):
    # 容量不足，票据进入等待；本流普通入队此时会抛 QueueFull。
    # 无需轮询：等已排队报文经 send_next/send_batch 确认发出、腾出空位后，
    # 票据会自动就绪，普通入队也抢不走这 4 字节。
    pass
```

### 收到部分确认后兑现

```python
# 回调只确认批次的前 k 包；只有这 k 包离队并释放容量，
# 其余报文连同调度余额、轮转次序保持批前状态。
confirmed = egress.send_batch(lambda batch: sink.writemsg(batch), 64)
if egress.reservation_ready(ticket):
    egress.enqueue_reserved(ticket, payload)   # 必须恰好等长
```

### 何时可以安全重试

```python
try:
    confirmed = egress.send_batch(send_many, 64)
except OSError:
    confirmed = []   # 非法前缀长度：状态未改，可立即重试
except BlockingIOError:
    confirmed = []   # 回调抛异常且原样传播：状态未改，等出口恢复再重试
# 返回 0（或上面的空列表）表示一个包都没确认，队列、调度、预留均未变化，
# 下一次调用会拿到完全相同的批次顺序；只要出口重新可写即可安全重试。
```

## 带截止时间承诺的共享出口 TimedEgress

`TimedEgress(quanta, *, flow_limit=65507, frame_limit=65507)` 在同一个本地出口上维护两类**各自独立的流内 FIFO**：普通生产者仍用 `enqueue(flow, payload)`，按字节 DRR 公平发包，`queued_bytes(flow)` 只统计普通队列；控制生产者用 `enqueue_due(flow, payload, deadline, *, now)` 提交带截止时间的报文。两类队列共用同一组配置流名（最多 4096 个），但不保证跨类顺序；控制队列合计最多 256 条，该数量上限独立于普通流的字节限额，满时报 `QueueFull`。未知流报 `KeyError`；非法帧、超过 4096 个流的配置、非法时刻报 `ValueError`。

时刻与截止时间都是非负整数 tick（不接受布尔值），同一实例观察到的 `now` 不可倒退——有效时刻即已观察到，即使该次调用随后被拒绝。出口一次只占用一条报文，每字节占一个 tick。

### 接收即兑现整组承诺

每次 `enqueue_due` 都从 `max(now, 出口空闲时刻)` 起，对“全部已接收未发控制帧 + 新帧”做一次 Lawler 反向调度（链状 FIFO 前序约束下最小化最大延迟），判断是否存在满足每流 FIFO 与各帧截止时间的完整发送顺序。不可行就抛 `DeadlineInfeasible`，**不改变任何队列或出口占用**；成功返回 `None` 且报文直接入队（不是预留未来空间）。只核新帧自身能否发完、或按原始截止时间排序却越过同流前件，都不算兑现承诺。截止时间恰好等于预计完成时刻仍算按期。

### 事件循环驱动的 run_one

`run_one(now, send)` 在出口仍占用或没有数据时返回 `None` 且不调用 `send`；否则至多调用一次 `send(payload)`，只有回调返回**等于帧长的整数**（布尔值不算）才视为本地接收成功，返回 `(lane, flow, size, finish)`，其中 `lane` 为 `"due"` 或 `"ordinary"`，`finish = now + size`。短写等非法返回抛 `OSError`，回调异常原样传播；这两种失败都不离队、不改普通调度、不占用出口，同一时刻可再试。

- 出口空闲且控制承诺仍可全部满足时，一条普通队首帧只有在“先发送它之后仍能兑现全部控制承诺”时才有资格参加本次 DRR。扫描时跳过不合格流：**不加量子、不扣余额、不移动该流**；未凑足余额的合格流轮转到活跃队列尾，流清空时余额归零。没有合格普通帧时才发送一条控制队首帧，并保证发走它后其余承诺仍可完成。
- 没有控制积压时，所有普通队首都有资格，逐包顺序与无节流的 `Egress` 完全一致；发控制帧不推进普通 DRR，只有成功的普通发送才使普通调度生效。
- 若出口空闲但事件循环叫晚了，导致已接收的控制承诺整体不可行，`run_one` 抛 `DeadlineOverrun`，不发普通帧也不偷偷移除控制帧。调用方用 `cancel_due(flow)` 显式撤下该流所有尚未发送的控制帧并得到撤下条数（撤下不影响已开始的出口占用或普通队列），再调用 `run_one` 时只按剩余承诺调度。

### 最小事件循环

```python
eg = TimedEgress({"P": 2, "S": 1, "A": 1, "B": 1})
eg.enqueue_due("A", b"a1", deadline, now=now)
now = ...
while eg._due or eg._active:
    try:
        result = eg.run_one(now, send)      # send(payload) -> len(payload)
    except DeadlineInfeasible:
        ...   # 仅 enqueue_due 会抛：这条承诺接不下，换截止时间或放弃，状态未变
    except DeadlineOverrun:
        eg.cancel_due(flow)                 # 叫晚了：显式撤下某流未发控制帧后继续
        continue
    except OSError:
        continue                            # 短写等非法返回：同一时刻重试
    except BlockingIOError:
        continue                            # 出口暂不可写：等可写后同一时刻重试
    if result is None:
        break                               # 出口占用中或已排空
    now = result[3]                         # 在下一条的预计完成时刻再唤醒
```

完整可运行示例见 `demo_timed.py`，分别演示接收阶段不可行、出口暂不可写、调用太晚三种处理。

## 本地运行

Python 3.9+，仅标准库；输入为自制数据报，网络只用回环。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
python3 demo_timed.py
```

可核对：一个流发三条 2 字节报文、另一个发一条 6 字节报文，实收均为 6 字节；队列满时第四条小报文没有进入出口。`demo_timed.py` 用注入 tick 演示 `TimedEgress` 的整组承诺判定、出口暂不可写重试与叫晚撤下。

算法参考：M. Shreedhar、G. Varghese，[Efficient Fair Queuing Using Deficit Round-Robin](https://doi.org/10.1109/90.502236)。本库自行实现并允许量子小于最大报文，不承诺每次选包的常数时间。
