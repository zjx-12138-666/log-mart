from __future__ import annotations


class HBaseSink:
    """Optional HBase Thrift sink. Install requirements-cluster.txt to use it."""

    def __init__(self, host: str = "localhost", port: int = 9090, table_name: str = "logmart:ads_hot_article"):
        import happybase  # type: ignore

        self.table_name = table_name
        self.connection = happybase.Connection(host=host, port=port)
        self.connection.open()
        families = {b"d": {}, b"m": {}}
        if table_name.encode() not in self.connection.tables():
            self.connection.create_table(table_name, families)
        self.table = self.connection.table(table_name)

    @staticmethod
    def row_key(dt: str, article_id: str) -> bytes:
        return f"{dt}#{article_id}".encode("utf-8")

    def publish_hot_articles(self, rows: list[dict]) -> int:
        with self.table.batch(batch_size=500) as batch:
            for row in rows:
                batch.put(
                    self.row_key(row["dt"], row["article_id"]),
                    {
                        b"d:title": str(row.get("title", "")).encode("utf-8"),
                        b"d:category": str(row.get("category", "")).encode("utf-8"),
                        b"m:pv": str(row["pv"]).encode(),
                        b"m:uv": str(row["uv"]).encode(),
                        b"m:hot_score": str(row["hot_score"]).encode(),
                        b"m:rank": str(row["rank"]).encode(),
                    },
                )
        return len(rows)

    def get(self, dt: str, article_id: str) -> dict:
        return self.table.row(self.row_key(dt, article_id))

    def close(self) -> None:
        self.connection.close()
