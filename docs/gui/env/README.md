### 下載與執行 Astraea GUI

所有檔案都放在 [snapshot release](https://github.com/opensource4you/astraea/releases/tag/snapshot)，由 `main` 分支的最新程式碼自動建構。

#### 應用程式（不需要安裝 Java）

| 平台                    | 檔案                           | 使用方式                                                        |
|-----------------------|------------------------------|-------------------------------------------------------------|
| Linux (Fedora/RHEL)   | `astraea-gui-linux.rpm`      | `sudo dnf install ./astraea-gui-linux.rpm` 後從應用程式選單開啟 `astraea` |
| Linux (Debian/Ubuntu) | `astraea-gui-linux.deb`      | `sudo apt install ./astraea-gui-linux.deb` 後從應用程式選單開啟 `astraea` |
| Linux (其他)            | `astraea-gui-linux.tar.gz`   | 解壓縮後執行 `Astraea/bin/Astraea`                                 |
| macOS (Apple Silicon) | `astraea-gui-mac.zip`        | 解壓縮後點兩下 `Astraea.app`                                        |
| Windows (x86-64)      | `astraea-gui-windows.zip`    | 解壓縮後點兩下 `Astraea/Astraea.exe`                                |

這些應用程式沒有經過簽章，所以 macOS 和 Windows 第一次開啟時會跳出安全性警告，需要手動允許執行。

#### 可執行的 jar（需要 Java 25 以上）

jar 檔已經內含該平台的 `JavaFX`，檔名為 `astraea-gui-<平台>.jar`

```shell
java -jar astraea-gui-linux.jar
```
