# mangahost-sources（MangaHost 源聚合器）

把所有**可用**的 bandcomic RESTful 漫画源聚合成**一个服务**，对 MangaHost App / 腕上漫画
暴露同一套规范接口。App 侧只需要选「聚合源」一个仓库，/config 就把所有子源一次给全。

## 结构

```
.
├── index.py                   # 入口（App 内置 Python 直接 from aggregator import app）
├── catalog.json               # 子源启用清单（enabled=true 的才启动）
├── requirements.txt
├── cloud-functions/
│   └── aggregator.py          # 聚合器：启动/探测子源 + 反向代理 + JSON URL 重写
└── sources/<key>/cloud-functions/backend.py   # 各子源（原封不动搬过来）
```

## 协议（对客户端）

| 路径 | 说明 |
|---|---|
| `GET /config` | 所有子源 /config 合并：键 `\<key\>-\<原名\>`，`apiUrl` 改写为 `\<base>/s/\<key\>` |
| `GET /health` | `{status, aggregator, ok, total}` |
| `GET /_status` | 每个子源的健康快照（启动失败原因也在里面） |
| `POST /_reload` | 重新探测子源（可选 `AGG_TOKEN` 鉴权） |
| `GET /s/\<key\>/<子源原路径>` | 透传到子源，JSON 里的 URL 全部重写为聚合器前缀 |

子源不需要任何改动：聚合器起子进程（`127.0.0.1:9400+`），代理时把
`http://127.0.0.1:\<port>/` 之类的 URL 统一改写成 `\<客户端看到的基址\>/s/\<key\>/`。

## 当前聚合情况（2026-12-25 实测）

| key | 名称 | 状态 | 说明 |
|---|---|---|---|
| bilibili | 哔哩哔哩漫画 | ✅ 启用 | search/detail/chapter/page 全通过（付费章节 403 属上游限制） |
| mangadex | MangaDex | ✅ 启用 | 全链路通过 |
| qqcomic | 腾讯动漫 | ✅ 启用 | 全链路通过 |
| bzmanga | 包子漫画 | ✅ 启用 | search/detail/chapter 通过（图片 CDN 偶发超时） |
| kuaikan | 快看漫画 | ⛔ 禁用 | chapter 上游 403（需 Cookie/风控） |
| jmcomic | JMComic | ⛔ 禁用 | chapter 上游 502（付费/域名风控） |
| copymanga | 拷贝漫画 | ⛔ 禁用 | 上游 TLS 断连 502 |
| ehentai | E-Hentai | ⛔ 禁用 | 上游超时 |

## 运行

```bash
pip install -r requirements.txt
PORT=9401 AGG_BASE_PORT=9410 python3 index.py
# 子源会监听 9410/9411/…；聚合器监听 9401
curl http://127.0.0.1:9401/_status
curl http://127.0.0.1:9401/config
```

环境变量：`PORT`（聚合器端口，默认 9401）、`AGG_BASE_PORT`（子源起始端口，默认 9400，
**注意避开聚合器端口**）、`AGG_PROBE_TIMEOUT`、`AGG_TOKEN`、`PY_EXE`、`PUBLIC_URL`。

## 更新方式

App 侧走 GitHub Release：本仓库发 release 时附带 `sources.zip`（聚合器 + 子源），
`RepoFetcher` 检测 release tag 与本地记录不同才拉取，相同就不拉。
