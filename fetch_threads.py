import json
import subprocess
from datetime import datetime


def fetch_threads_posts(keyword: str):
    return [
        {
            "id": "test_123",
            "user": {"username": "test_user"},
            "text": f"Тестовый пост про {keyword}",
            "created_at": "2024-12-15T12:34:56Z",
            "url": "https://threads.net/@test_user/post/test_123"
        }
    ]


def run_clickhouse_sql(sql: str):
    command = [
        "docker", "exec", "-i", "clickhouse",
        "clickhouse-client",
        "--multiquery"
    ]

    subprocess.run(
        command,
        input=sql.encode("utf-8"),
        check=True
    )


def main():
    keyword = "magnumgo"

    fetched_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")
    load_date = datetime.utcnow().strftime("%Y-%m-%d")

    # FULL RELOAD
    run_clickhouse_sql("TRUNCATE TABLE stg_threads.threads_posts_raw;")

    posts = fetch_threads_posts(keyword)

    values = []
    for p in posts:
        values.append(
            f"('{keyword}', '{p['id']}', '{json.dumps(p, ensure_ascii=False)}', "
            f"'{fetched_at}', '{load_date}')"
        )

    insert_sql = f"""
    INSERT INTO stg_threads.threads_posts_raw
    (keyword, source_post_id, raw_json, fetched_at, load_date)
    VALUES
    {','.join(values)};
    """

    run_clickhouse_sql(insert_sql)

    print(f"Loaded {len(posts)} rows into stg_threads.threads_posts_raw")


if __name__ == "__main__":
    main()
