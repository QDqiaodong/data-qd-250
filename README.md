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

## 本地运行

Python 3.9+，仅标准库；输入为自制数据报，网络只用回环。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
```

可核对：一个流发三条 2 字节报文、另一个发一条 6 字节报文，实收均为 6 字节；队列满时第四条小报文没有进入出口。

算法参考：M. Shreedhar、G. Varghese，[Efficient Fair Queuing Using Deficit Round-Robin](https://doi.org/10.1109/90.502236)。本库自行实现并允许量子小于最大报文，不承诺每次选包的常数时间。
