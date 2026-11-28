# Byte-Fair Datagram Egress

多个流共用一个数据报出口时，按分组数轮转会让大分组流得到更多带宽。出口通过 `Egress.enqueue(flow, bytes)` 写入独立的有界 FIFO；`send_next(send)` 以按流配置的字节量子执行 DRR（Deficit Round Robin），一次把一整个数据报交给公共出口。量子不足的流轮转并保留余额，队列清空时归零；发送成功才扣余额和排队字节。示例由真实回环 UDP 接收端核对发出的数据报。

当流达到排队字节上限，拒绝本次入队并保留已有数据。出口返回短写或抛异常时保留报文与该轮发送机会；调用者负责等出口恢复再尝试。发送回调必须全写或不写，且不能重入调度器。调度器保证的是选择与提交到本地出口，不承诺 UDP 端到端投递。基线是单进程、单所有者，不做拥塞协议、路由、限速计时或跨进程协调。

## 本地运行

Python 3.9+，仅标准库；输入为自制数据报，网络只用回环。

```sh
python3 -m unittest discover -s tests -v
python3 demo.py
```

可核对：一个流发三条 2 字节报文、另一个发一条 6 字节报文，实收均为 6 字节；队列满时第四条小报文没有进入出口。

算法参考：M. Shreedhar、G. Varghese，[Efficient Fair Queuing Using Deficit Round-Robin](https://doi.org/10.1109/90.502236)。本库自行实现并允许量子小于最大报文，不承诺每次选包的常数时间。
