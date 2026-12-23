# 样例数据

- `access_log.jsonl`：固定种子生成的 50 行内容平台访问日志，用于快速查看字段结构。
- `articles.csv`：与样例日志配套的 8 篇文章维表。

这些文件只用于阅读字段，不是性能基准输入。完整实验由以下命令重新生成 ODS 分区目录并运行：

```bash
PYTHONPATH=src python scripts/bootstrap.py --events 100000 --days 7 --seed 42 --end-date 2026-12-22
```

所有数据均为模拟数据，不含真实用户或公司日志。
