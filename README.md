# Global Knowledge Decay Observatory · 全球知识消失数据库

2026-12-25 UTC 数据快照，包含七类初始来源和 44 个语言版本的维基百科外链表。围绕引用来源、网址去重和跨期核验开展研究。

| 指标 | 记录数 |
| --- | ---: |
| 完整网址字符串去重 | 129,892,154 |
| 排除常见站内、工具和存档回放地址后的候选网址 | 100,000,000 |
| 全部来源的链接位置 | 217,854,961 |
| 其中 Wikimedia 外链位置 | 215,851,404 |
| 首批七类来源的链接位置 | 2,003,557 |

候选网址尚未全部联网验证。Wikimedia 外链表包含站内导航、模板和脚注等各种位置。最后一批乌克兰语数据在达到目标时截断。不同语言的覆盖范围不均衡，不能用这个样本推断全球链接失效率。

## 数据下载与查询

完整快照通过 [v1.0.0 Release](https://github.com/xiaoyangyyy/global-knowledge-decay-observatory/releases/tag/v1.0.0) 分表提供。需要仓库读取权限。数据准备期间可先查看 [批次统计及来源](data/batches.csv) 和 [DuckDB 表结构](data/schema.sql)。

在仓库根目录下载并校验文件。使用 Python 3.11、GitHub CLI 和 DuckDB 1.4.2。

~~~sh
gh release download v1.0.0 -R xiaoyangyyy/global-knowledge-decay-observatory -D assets
python -m pip install duckdb==1.4.2
python scripts/restore.py assets current.duckdb
~~~

也可以直接对已下载的 Parquet 文件使用 DuckDB 查询。

~~~sql
SELECT b.lang, c.eligible, b.positions
FROM read_parquet('assets/batches-*.parquet') b
JOIN read_parquet('assets/census-*.parquet') c USING (batch)
ORDER BY c.eligible DESC;

SELECT id, url, first_batch
FROM read_parquet('assets/urls-*.parquet') LIMIT 10;
~~~

- urls.id 标识网址，first_batch 记录首次出现的批次。重建脚本提供 eligible_urls 视图，沿用采集时的筛选规则。
- wiki_edges 通过 id 关联 urls，通过 batch 关联 batches。page_id 和 link_id 对应来源页和链接位置。批次中的 updated 为来源时间，imported 为入库时间。
- seed.zip 含 GKDO-global.sqlite 和 GKDO-methods.zip。初始批次的 id 对应 SQLite 的 urls.url_id。详见[初始来源方法及署名](seed/README.md)。
- checks.zip 单独提供 checks.sqlite 中已完成的 116 条核验记录，其中 3 条 Alive、1 条 Content Drift、112 条 Unknown。以网址关联，核验样本可能含候选集外任务，未检查的地址不能推定为存活或失效。
- [采集与核验](outputs/GKDO/) 包含当期 Windows 后台任务的 Python 源码。月度核验每轮最多抽查 2,400 个网址。克隆仓库不会启动采集或安排定时任务。原运行环境使用 E 盘，在另一台机器运行前需调整本地路径并准备数据库。读取快照只需上面的重建脚本。

## 来源和使用边界

初始论文数据来自 Tobin、Grover 和 Zhou 的 [Hiberlink project data](https://doi.org/10.7488/ds/230)，按 [ODC-By](seed/ODC-By.txt) 署名。维基百科数据来自 [Wikimedia Dumps](https://dumps.wikimedia.org/) 和各语言项目贡献者，参见[使用条款](https://dumps.wikimedia.org/legal.html)。原始链接可能易主、包含个人信息或指向不安全的内容。公开再发布前须复核隐私、许可和署名。自动访问应遵守站点访问规则、限速及退避要求。
