### Build and Test Project

本專案是單一模組的 Gradle 專案：

- `src/main/java/org/astraea/gui`: 圖形化界面
- `src/main/java/org/astraea/common`: GUI 使用的 Kafka admin、metrics 等工具
- `src/test/java/org/astraea/it`: 測試用的嵌入式叢集

以下示範如何建構與測試本專案

#### 建構專案並忽略測試 ####
    ./gradlew clean build -x test

#### 清理並測試整個專案 ####
    ./gradlew cleanTest test

可以至 `./build/reports/tests/test` 查看測試報告

#### 只測試特定類別 ####
    ./gradlew cleanTest test --tests AdminTest

#### 清理先建構之資料
    ./gradlew clean 

#### 運行 GUI 程式 ####

先建構可執行的 jar 檔案

    ./gradlew shadowJar

可在 `./build/libs` 下找到可執行的 jar 檔案 (`astraea-gui-[VERSION]-all.jar`)

    java -jar ./build/libs/astraea-gui-[VERSION]-all.jar

- 請將`[VERSION]`替換為建構完成後所顯示之版本號（例如：_java -jar astraea-gui-0.3.0-all.jar_）
#### 透過 docker 運行專案測試 ####

運行docker container

    docker run --rm -ti \
    -v $HOME/project/astraea:/tmp/astraea \
    ghcr.io/opensource4you/astraea/deps \
    /bin/bash

在運行的 container 中移至 `/tmp/astraea` 後，透過上方方式測試專案
