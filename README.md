![alt text](./logo/opening.gif)

# 維護者

| 名字  | 電子信箱                      | profile                            |
|-----|---------------------------|------------------------------------|
| 蔡嘉平 | chia7712@gmail.com        | https://github.com/chia7712        |
| 王懿宸 | warren215215@gmail.com    | https://github.com/wycccccc        |
| 方竫泓 | fjh7777@gmail.com         | https://github.com/chinghongfang   |
| 李政憲 | garyparrottt@gmail.com    | https://github.com/garyparrot      |
| 孫祥鈞 | sean0651101@gmail.com     | https://github.com/qoo332001       |
| 鄧智懋 | zhimao.teng@gmail.com     | https://github.com/harryteng9527   |
| 陳嘉晟 | haser1156@gmail.com       | https://github.com/Haser0305       |
| 李兆恆 | chaohengstudent@gmail.com | https://github.com/chaohengstudent |
| 李宜桓 | yi.huan.max@gmail.com     | https://github.com/MaxwellYHL      |

# Astraea GUI

`Astraea` 是一個簡單好用的 `Kafka` 圖形化工具，全程使用 `Kafka` 官方 APIs 來調閱與設定叢集資訊

1. [GUI](docs/gui/README.md): 說明如何下載、設定與使用 `Astraea GUI`
2. [Build](docs/build_project.md): 說明如何建構與測試本專案

本專案過去包含的 `Performance Tool`、`Web Server`、`Partitioner`、`Balancer` 工具以及 `Connector` 等模組已經移除，
需要的話請參考 [移除前的程式碼](https://github.com/opensource4you/astraea/tree/038b54239296505811ae059eb4a182e4e83cc493)

# 測試用腳本

`docker` 資料夾下的腳本可以用容器快速建立測試用的服務

1. [快速啟動 Kafka](./docs/run_kafka_broker.md): 使用容器化的方式快速建立`kafka broker`服務
2. [快速啟動 Worker](./docs/run_kafka_worker.md): 使用容器化的方式快速建立`kafka worker`服務
3. [快速啟動 Zookeeper](./docs/run_zookeeper.md): 使用容器化的方式快速建立`zookeeper`服務
4. [快速啟動 Prometheus](./docs/run_prometheus.md):  建構`Kafka`叢集資訊收集系統
5. [快速啟動 Grafana](./docs/run_grafana.md): 建置圖形化介面監控`kafka`叢集使用狀況

# Kafka Q&A

* [Kafka Q&A](./docs/kafka_Q&A.md): 整理`Kafka`在使用上可能會遇到的問題以及解決方法

# 技術發表

`Astraea` 鼓勵貢獻者參與研討會做技術發表，各年度的發表請見下列連結：

[2022 年度](https://github.com/opensource4you/astraea/issues/238)

上述報告和測試所使用的硬體詳細資訊：[Astraea 測試用硬體](https://github.com/opensource4you/astraea/issues/130)

# 社群活動

`Astraea` 定時舉辦線下活動，各年度活動請見下方連結

[2022 聖誕節](https://github.com/opensource4you/astraea/issues/830)