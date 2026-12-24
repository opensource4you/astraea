### about

`About` 頁面上方顯示版本與專案連結（網站、文件、回報問題、下載），下方的表格列出版本、執行檔位置、維護者，以及目前是否為最新版

![about](about_version_1.png)

## 自動更新

main 分支的最新版固定發布在 [snapshot release](https://github.com/opensource4you/astraea/releases/tag/snapshot)

* 進入頁面時會檢查 `latest build`，顯示 `up to date` 或 `new build is available`
* 點擊 `UPDATE` 並確認後，會下載對應作業系統的 jar、驗證 sha256、取代目前執行的 jar，然後自動重新啟動
* 此功能只在以 `java -jar` 執行時可用。重新啟動會關閉由 GUI 啟動的本地叢集
* Windows 不允許覆蓋執行中的檔案，新版會存成同目錄下的 `astraea-gui-windows.jar.new`，請關閉程式後手動取代
