# 全球知识消失数据库 · 首批数据说明

2026-12-23 UTC。七类来源，共 472,460 条来源记录、2,003,557 个链接位置、1,066,299 个去重候选网址。数据库单独提供为 GKDO-global.sqlite。本包保存处理代码、抽查结果和较小的输入表。

## 使用

在 SQLite 客户端打开 GKDO-global.sqlite。先查看 source_summary，再查询 links 视图。以下 SQL 可直接执行。

    SELECT * FROM source_summary ORDER BY link_positions DESC;
    SELECT category, source_url, position, role, url FROM links WHERE host='www.w3.org' LIMIT 20;
    SELECT COUNT(DISTINCT url_id) FROM citations JOIN documents USING(document_id)
      WHERE category='paper' AND source_year=2005;
    SELECT embedded_original, snapshot_utc, u.url AS replay
      FROM archive_pointers p JOIN urls u ON p.replay_url_id=u.url_id
      WHERE same_footnote=1 LIMIT 20;
    SELECT u.url, l.* FROM live_checks l JOIN urls u USING(url_id);

## 统计口径

- 来源记录按原库的记录标识保留，不保证跨库的同一篇文章只出现一次。论文占链接位置的约 98.5%。 arXiv 用首次提交年份，Elsevier 和 PMC 优先取出版年份。1997 至 2012 年为主体，源文件另含 8,222 条 2013 年记录及 16 条未定年记录。2005 年组共 21,701 条论文来源记录、70,347 个链接位置及 50,629 个不同网址。论文后续修订可能引入新链接，不能把年份直接当作每个网址的首次引用年份。
- documents 保存来源，source_locator 对论文是 Hiberlink 压缩包成员路径，wiki 是条目入口。PMC 原文件缺少直接论文标识，193,713 条以原文件路径和 pmc_title 追溯，source_url 留空。ingested_utc 记录源文件处理或网页取得时间。维基的 language 指站点版本，country_topic 仅标注国家主题条目。42 个国家主题条目来自英文版，其他多语言样本聚焦 Wayback Machine 和链接失效。
- citations.position 是原列表中的位置或脚注编号。角色包含正文外链、参考文献、Wayback 指针、数据集落地页及关联资源。非论文来源来自选定页面与 DataCite 的少量 API 结果，非全量。新闻仅有一篇 2008 年 Wikinews，政府为英国两份政策或指导文件，国际组织为五份联合国可持续发展目标报告的读者说明，开源为三页 Python 文档。IPCC 页面访问被拒，未收录。
- 仅保留符合基本格式的 HTTP(S) 候选，过滤部分疑似个人信息和敏感参数。去重采用处理后字符串相等，保留协议、片段、参数与大小写。包含 DOI 解析地址、存档地址和可能截断的链接。网址未经全面安全检查，历史域名可能易主。不得将列表直接当作可信访问目标。公开分享前应另查内容权利与隐私风险。
- archive_pointers 是从维基脚注解析的回放地址。snapshot_utc 来自地址，same_footnote=1 表示脚注同时列出完全相同的原网址。archive_queries 记录 12 个指定地址在 2005 和 2025 年附近的 24 次查询，found 仅表示接口返回快照线索，no_result 不排除别处有快照。错误不是原站失效证据。live_checks 是经 robots 检查后的低频有限 HTTPS GET，不跟随跳转。partial_sha256 只针对读取的首个响应块，不能直接判断内容漂移。没有全量七状态判定，没有配置周期任务。
- 仅按主机名和地址计数，不按国家外推。要估算证据损失率，需分层采样并验证引用当时的快照、文中论据和后续文本。网页返回 200 不能替代这些证据。

## 复建

本包中 gkdo 目录保存脚本。Python 3.11 标准库可运行离线部分。解压到新目录，从 https://doi.org/10.7488/ds/230 下载四个压缩包放在此目录。arxiv_art.tar.gz 改名为 arxiv.tar.gz，其余三个文件名保持不变。用 SHA256SUMS.txt 校验输入包。只使用与本次校验和完全匹配的文件。

    python gkdo/papers.py arxiv els_art1 els_art2 pmc_art
    python gkdo/merge.py arxiv els_art1 els_art2 pmc_art more finish
    python gkdo/evidence.py

运行结果在 global.sqlite。采集时间会变化。已完成的论文文件按名称跳过，已提交的批次可继续导入。需要完全重建时另用空目录。非论文批次使用 more.ndjson、queries.ndjson 和 probe.ndjson 重放，无需访问原网站。联网脚本另外依赖 requests、beautifulsoup4、lxml，运行会发出真实请求。more.py 使用 当批提取的 interlanguage 链接列表作为起点。请求受站点访问约束，不能用于不受限的批量抓取。

## 来源及署名

- Richard Tobin, Claire Grover, Ke Zhou (2015), Hiberlink project data, 1997–2012, University of Edinburgh. https://doi.org/10.7488/ds/230 。论文衍生数据遵循 ODC Attribution License，见 ODC-By.txt 与 https://opendatacommons.org/licenses/by/1-0/ 。
- Wikimedia 各版本贡献者。永久修订地址随记录保存。新闻样本见 https://en.wikinews.org/wiki/US_voters_go_to_the_polls 。
- DataCite 公共元数据接口 https://api.datacite.org/dois ，联合国统计司 https://unstats.un.org/sdgs/report/2024/note-to-reader/ ，英国政府 https://www.gov.uk/government/publications/open-standards-principles/open-standards-principles ，Python 项目 https://docs.python.org/3/library/urllib.parse.html 。各条具体来源见数据库。仅收录链接与定位元数据，未再发布网页正文。
