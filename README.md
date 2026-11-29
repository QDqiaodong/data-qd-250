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

## 崩溃可恢复的持久化出口 DurableEgress

`DurableEgress(state_dir, quanta, *, flow_limit=32768, frame_limit=8192)` 把逐包 DRR 队列持久化到本地状态目录：目录不存在时创建，再次打开必须使用等价配置（同一组流名与量子、同一组容量），配置不符报 `ValueError`，原状态仍可用原配置打开。配置支持 1–32 个流，流名为非空且 UTF-8 编码至多 64 字节的字符串，量子为 1–65507 的整数；容量满足 `1 <= frame_limit <= min(flow_limit, 8192)` 且 `flow_limit <= 32768`，全目录同时最多留存 256 条报文。同一目录同一时间只能有一个活跃所有者（调用方保证），回调不得重入；`close()` 释放资源。所有成功返回的入队、发送与核对在返回前已落盘：进程被强制结束后，复原要么看到完整旧结果、要么看到完整新结果。

发送回调变为 `send(flow, attempt_id, payload)`：`attempt_id` 是目录生命周期内不重复的正 64 位有符号整数（耗尽时在调用出口前报 `OverflowError`）。回调返回等于包长的整数表示本地出口完整接收，正常消耗该包并提交 DRR 进度；回调抛 `BlockingIOError` 表示确定本地一个字节都未接收，原样传播，报文与 DRR 顺序不变，下次重试自动换新编号。其他异常或非法返回都意味着结果不明：`send_next` 抛 `DeliveryUncertain`（含 `flow` 与 `attempt_id` 属性），该报文留在队首，对应流退出当前 DRR 访问并被隔离（其余流的相对活跃顺序、余额与未结束访问保持不变），直到核对。进程在回调期间崩溃也一样：重新打开后，凡持久状态无法证明结果的尝试都出现在 `uncertain()` 返回的 `{flow: attempt_id}` 清单里（打开目录本身不会隐式发包）。

调用方查清本地出口的记录后用 `settle(flow, attempt_id, *, accepted)` 核对（`accepted` 只收严格布尔）：`True` 移除待核对的队首一次，`False` 保留原报文在队首；两种情况都解除隔离，若仍有报文，该流以零余额加入当前活跃队列尾，不重算其他流的进度。过期、串流或未登记的编号报 `ValueError`，既不解开隔离也不移除报文。无待核对流时（包括关闭重开后），未出故障的发送顺序与普通 `Egress` 完全一致。

### 什么时候可以直接重试，什么时候必须先核对

- `BlockingIOError`：出口确定一个字节都未接收 → 等出口恢复后直接重试即可。
- `DeliveryUncertain` 或重启后 `uncertain()` 清单里的尝试：报文可能已被本地出口接收。盲目重发会产生重复，直接丢弃会漏发 —— 必须先查本地出口自己的记录，再 `settle`。

### 最小示例：入队、发送、重开核对

```python
import os
import tempfile
from egress import DeliveryUncertain, DurableEgress

# 模拟“本地出口”：它自己的日志才是判断接收与否的依据。
egress_log = set()

def sink(flow, attempt_id, payload):
    egress_log.add(attempt_id)          # 本地出口完整接收了该数据报
    return len(payload)

with tempfile.TemporaryDirectory() as tmp:
    state = os.path.join(tmp, "egress-state")
    eg = DurableEgress(state, {"A": 4, "B": 2})
    eg.enqueue("A", b"hello")
    print(eg.send_next(sink))           # ('A', 5)：本地出口已接收
    eg.enqueue("B", b"bye")
    eg.close()                          # 进程随时可能退出；已确认的结果都已落盘

    eg = DurableEgress(state, {"A": 4, "B": 2})   # 重开必须等价配置
    print(eg.uncertain())               # {}：没有结果不明的尝试
    print(eg.send_next(sink))           # ('B', 3)：DRR 进度跨重启延续

    eg.enqueue("A", b"again")
    try:
        eg.send_next(lambda flow, aid, payload: 0)   # 非法返回：结果不明
    except DeliveryUncertain as exc:
        # 不要直接重发：先查本地出口记录，再核对。
        eg.settle(exc.flow, exc.attempt_id,
                  accepted=exc.attempt_id in egress_log)
    print(eg.send_next(sink))           # ('A', 5)：未接收的 again 原样重发
    eg.close()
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

## UDP 消息分片：FragmentEgress / FragmentReceiver

消息可能大于路径允许的 UDP 负载，路径切换后原来能发的分片也可能变得过大。`FragmentReceiver(flows, *, receive_budget=1048576)` 与 `FragmentEgress(quanta, packet_limits)` 是配对的收发双方，共享 1–256 个整数流号（1–65535）。每个 UDP 负载以大端 `!HIII` 编码 14 字节头（流号、消息序号、消息总长、分片起始偏移），后接原始内容，整包至多 1232 字节；偏移与非尾片结束位置都是 32 的倍数，左闭右开，无应用级填充。可用模块级 `pack_fragment` / `decode_fragment` 独立编解码。

### 本地接收与完整消息交付是两件事

- `FragmentReceiver.receive(datagram)` 的返回值区分两层含义：返回 `None` 只表示这个 UDP 负载被本地接收（或属于已交付序号的旧分片、或同值重复），**不代表消息完整**；只有某条消息首次补齐时才返回一次 `(flow, seq, message_bytes)`。冲突字节、超前序号、总长不一致、非法线格式报 `ValueError`，未知流报 `KeyError`，超 `receive_budget` 报 `QueueFull`，两种拒绝都整片生效、不改变接收进度。
- `FragmentEgress.send_next(send)` 成功只说明本地出口完整接收了该 UDP 负载（回调返回等于整包长度的整数），不代表接收端拿到。短写或非法返回报 `OSError`、回调异常原样传播，两种失败都不推进分片游标与 DRR，重试给出相同数据报。

### 何时送回报告、何时显式补发

接收端不会主动联系发送端。调用方在合适的时机调用 `receiver.report(flow, seq)` 取得 `(complete, ranges)`：未完成时 `ranges` 是接收端**实际保留**的字节区间（按偏移排列、相接合并），完成后返回 `(True, ())` 且可重复查询。把该报告原样交给 `egress.feedback(flow, seq, report)`：

- 未完成报告只增覆盖并**自动重启一轮补发**——发送端以累计覆盖重新从低偏移发送缺口，已被报告覆盖的字节不会重发，已报告区间不会被分片跨越；调用方随后继续驱动 `send_next` 即可，不需要也没有单独的“补发”开关。
- 完成报告才把消息移出队首、释放发送侧容量，并让同流下一条消息取得发送资格。等待报告期间同流不得越过队首，其他有可发分片的流仍按 DRR 正常发送。
- 路径缩窄时调用 `set_packet_limit(flow, limit)`：只改后续包长约束，不重置 DRR、也不重启补发轮次。

### 最小可运行示例

```python
from egress import FragmentEgress, FragmentReceiver, decode_fragment

message = bytes((i * 7 + 3) % 256 for i in range(160))
receiver = FragmentReceiver({1, 2})
egress = FragmentEgress(quanta={1: 512, 2: 256},
                        packet_limits={1: 78, 2: 78})
seq = egress.enqueue(1, message)          # 返回本流消息序号（从 1 递增）

on_wire = []
def local_sink(datagram):
    on_wire.append(datagram)             # 模拟共享 UDP 出口的本地接收
    return len(datagram)

# 首次发送：78 字节包长下切成 [0,64) [64,128) [128,160)
while egress.send_next(local_sink) is not None:
    pass

# 模拟丢包：只把尾片和首片送到接收端（乱序、重复都合法）
receiver.receive(on_wire[2])
receiver.receive(on_wire[0])
receiver.receive(on_wire[0])             # 同值重复只计一次
print(receiver.report(1, seq))           # (False, ((0, 64), (128, 160)))

# 路径缩窄到 46；把接收端实际保留的字节报告送回发送端，触发缺口补发
egress.set_packet_limit(1, 46)
egress.feedback(1, seq, receiver.report(1, seq))
repair = []
while True:
    result = egress.send_next(lambda d: (repair.append(d), len(d))[1])
    if result is None:
        break                            # 缺口已全部交给本地出口

# 补发包到达后消息才完整交付；receive 的 None 与交付元组不要混淆
for gram in repair:
    delivered = receiver.receive(gram)
assert delivered == (1, seq, message)

# 完成报告回传，发送端才释放该消息、放行同流下一条
egress.feedback(1, seq, receiver.report(1, seq))   # (True, ())
```

## 遥测接收网关：订阅回放与发布背压 TelemetryGateway

`TelemetryGateway(flows, *, receive_budget=1048576, delivery_budget=4194304, delivery_slots=4096, replay_limit=128)` 直接接收 `FragmentEgress` 发出的 UDP 负载，把补齐后的完整消息发布给本地订阅者，并让稍晚上线的订阅者先补读近期消息再接着读新消息。它沿用 `FragmentReceiver` 的流号、`!HIII` 线格式、每流序号与分片语义；分片预算 `receive_budget` 的范围与计数口径完全不变，补齐消息的末片同样受该预算检查。

### 发布与容量

- `receive(datagram)` 在未补齐、或收到合法旧片时返回 `None`；某条消息首次补齐时返回 `(publication_id, flow, seq)`。`publication_id` 在实例内从 1 全局递增。非法线格式、冲突、超前序号、未知流、分片预算不足沿用接收端原有错误。
- 交付侧由 `delivery_budget`（1–4194304 字节）与 `delivery_slots`（1–4096 条）共同限制**同一组实际保留的发布记录**：同一发布的正文被多个订阅者持有、或同时留在回放窗口，也只计一条、一份长度；内容相同但发布编号不同的消息分别计费。`buffered_bytes()` 返回这个字节总量。
- 仅当没有匹配订阅且 `replay_limit == 0` 时，发布可直接完成、不保留正文，但仍返回编号并推进该流。
- 只有合法、通过分片预算检查且会补齐消息的分片才会检查交付容量。放不下时抛 `PublishFull`（`QueueFull` 的子类）。**该分片整片未接收**：报告保留调用前的区间与未完成状态，编号、回放窗口、订阅可读内容、其他流的组装进度都不变，同一末片可原样重试。
- `report(flow, seq)` 返回 `(complete, ranges)`，与接收端契约一致，可直接交给 `FragmentEgress.feedback`。完成只表示完整消息已在网关发布，订阅者可以稍后处理；发送端取得该完成报告后才能发送同流下一条。

### 订阅、回放与逐订阅确认

- `subscribe(flows, *, replay=0)` 新建订阅，`flows` 是已配置的 1–256 个流号集合，`replay` 为 0–128。返回实例内从 1 递增、注销后也不复用的整数句柄（上限 `2**63-1`，耗尽报 `OverflowError`）；同时最多 64 个订阅，满报 `QueueFull`。订阅先取得当时回放窗口中最近的至多 `replay` 条匹配消息，再接收创建后成功发布的所有匹配消息，两部分按 `publication_id` 升序交付。创建订阅只引用已有窗口历史，不增加当前计费容量。
- `peek(handle)` 返回该订阅第一条待确认的 `(publication_id, flow, seq, message_bytes)` 或 `None`；`ack(handle, publication_id)` 只允许确认当前队首，成功返回 `None`。别的订阅是否已确认不影响当前资格。越过队首、重复确认、空订阅确认报 `ValueError`；非法句柄形状报 `ValueError`，形状合法但未知或已注销的句柄报 `KeyError`。`unsubscribe(handle)` 释放该订阅全部交付义务。
- 确认或注销会释放已不属于任何订阅、也不在回放窗口中的记录；它们本身不会缩短或扩长回放窗口。

### 回放窗口的后缀规则

每次成功发布后，若 `replay_limit > 0`，回放窗口是「上一次仍对新订阅可见的发布 + 本次发布」中按发布顺序可保留的**最长连续后缀**，条数不超过 `replay_limit`。计算容量时先计入所有订阅尚未确认的消息，同一消息与窗口重叠只计一次；该后缀必须包含本次发布。若连「必须保留的交付义务 + 本次发布」都放不下，则发布失败。较老记录可因既有订阅继续占容量，但一旦退出窗口就不能再被新订阅回放、也不能因后来容量释放而复活。`replay_limit == 0` 时窗口始终为空。

### 最小可运行示例：回放、逐订阅确认、报告未完成时等待补发

```python
from egress import FragmentEgress, PublishFull, TelemetryGateway

gateway = TelemetryGateway({1}, delivery_budget=64, delivery_slots=2,
                           replay_limit=2)
sender = FragmentEgress({1: 512}, {1: 46})

def deliver():
    """把发送端当前可发的分片逐片交给网关（本地出口须返回整包长度）。"""
    while True:
        def sink(datagram):
            gateway.receive(datagram)      # 某片可能补齐并发布一条完整消息
            return len(datagram)
        if sender.send_next(sink) is None:
            return

# 先发布两条 32 字节消息，构成回放历史（发布 1、2）。
seq1 = sender.enqueue(1, b"a" * 32)
deliver()
sender.feedback(1, seq1, gateway.report(1, seq1))   # 完成报告才释放队首
seq2 = sender.enqueue(1, b"b" * 32)
deliver()
sender.feedback(1, seq2, gateway.report(1, seq2))

# 稍晚上线的订阅者：先补读窗口里最近 2 条历史，再接着读后续新消息。
sub = gateway.subscribe({1}, replay=2)
print(gateway.peek(sub)[:3])           # (1, 1, 1)（发布 1，尚未确认）

# 一条 64 字节消息切成 [0,32) [32,64)：首片后交付侧已满。
seq3 = sender.enqueue(1, b"x" * 64)
first = []
sender.send_next(lambda d: (first.append(d), len(d))[1])
gateway.receive(first[0])              # [0,32) 到达，返回 None
try:
    second = []
    sender.send_next(lambda d: (second.append(d), len(d))[1])
    gateway.receive(second[0])         # 补齐但放不下 -> PublishFull
except PublishFull:
    # 报告仍为未完成；把实际报告交回发送端，等它只补发缺口。
    sender.feedback(1, seq3, gateway.report(1, seq3))

# 订阅者逐条确认释放容量后，重试缺口即可完成发布（发布 3）。
while gateway.peek(sub) is not None:
    publication_id, flow, seq_no, body = gateway.peek(sub)
    gateway.ack(sub, publication_id)
deliver()                              # 只补发 [32,64)

# 完成报告送达，发送端才释放队首、放行同流下一条。
sender.feedback(1, seq3, gateway.report(1, seq3))
```

完整可运行示例见 `demo_gateway.py`。

## 本地运行

Python 3.9+，仅标准库；输入为自制数据报，网络只用回环。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
python3 demo_timed.py
python3 demo_fragment.py
python3 demo_gateway.py
```

可核对：一个流发三条 2 字节报文、另一个发一条 6 字节报文，实收均为 6 字节；队列满时第四条小报文没有进入出口。`demo_timed.py` 用注入 tick 演示 `TimedEgress` 的整组承诺判定、出口暂不可写重试与叫晚撤下。`demo_gateway.py` 演示发布背压、订阅回放与逐订阅确认。`tests/test_durable_egress.py` 覆盖 `DurableEgress` 的重开续发、回调拒收重试、子进程崩溃后的待核对恢复、两种核对分支，以及无人值守场景的磁盘占用与写入量预算。`tests/test_fragment.py` 覆盖分片收发的乱序/重复/冲突整片拒绝、接收预算、按报告窄路径补发与短写重试、逐包 DRR 字节计费，并在独立子进程中用 `tracemalloc` 核对 256 流声明大消息时的净峰值内存低于 8 MiB。`tests/test_telemetry_gateway.py` 覆盖网关的发布/背压整片回滚、回放后缀收缩、跨订阅独立确认，并在独立子进程中核对 64 订阅 × 32 条 64 KiB 消息的净峰值内存低于 10 MiB。

算法参考：M. Shreedhar、G. Varghese，[Efficient Fair Queuing Using Deficit Round-Robin](https://doi.org/10.1109/90.502236)。本库自行实现并允许量子小于最大报文，不承诺每次选包的常数时间。
