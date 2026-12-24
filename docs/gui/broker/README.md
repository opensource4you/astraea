### broker

`Brokers` 頁面提供查看 `brokers` `configs` `cluster configs` `metrics` 與 `folders` 等資訊

- [brokers](#brokers)
- [configs](#configs)
- [metrics](#metrics)
- [folders](#folders)

### brokers
`brokers` 可以查詢所有或特定`broker/host`的基本資訊

![broker-basic 1](broker_basic_1.png)
*顯示所有`broker`資訊*

![broker-basic 2](broker_basic_2.png)
*指定特定`broker id`的資訊（舊版畫面）*


### configs

可以查詢`broker`內的各項`config`，搜尋部分支援正規表示法，可以進一步過濾查詢資料

並且支援修改broker之設定：在表格中雙擊（或按右鍵選 `alter`）要修改的值。整個叢集共用的設定在 `cluster configs`

![broker-config 1](broker_config_1.png)
*不指定`config key`*

![broker-config 2](broker_config_2.png)
*指定`broker id`（舊版畫面）*


### metrics

可以取得`broker`的各項指標，搜尋可支援正規表示法

需要在 `Connection` 頁面輸入 `broker JMX port` 才可以使用此頁面

指標種類有以下項目:

- info
- zookeeper request
- zookeeper session
- host
- controller
- controller state
- network
- delayed operation
- replica
- broker topic

![broker-metrics 1](broker_metrics_1.png)
*進入頁面時預設勾選 `info`，可再勾選其他種類*

### folders

可以在此看到所有`broker`中的`folder`資訊，有其位置，大小等資訊

並且可以透過歸表示法進行搜尋

![broker-alter 1](broker_alter_1.png)
*查看`folder`資訊（舊版畫面）*