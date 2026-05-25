import os
import re
from flask import Flask, render_template, request
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc

app = Flask(__name__)
UPLOAD_FOLDER = "uploads"
os.makedirs(UPLOAD_FOLDER, exist_ok=True)

spark = SparkSession.builder \
    .appName("ApacheLogAnalyzer") \
    .master("local[*]") \
    .getOrCreate()


log_pattern = re.compile(
    r'(?P<ip>\S+) \S+ \S+ \[(?P<time>.*?)\] '
    r'"(?P<method>\S+) (?P<url>\S+) (?P<protocol>.*?)" '
    r'(?P<status>\d{3}) (?P<size>\S+)'
)


def parse_log(line):
    match = log_pattern.match(line)
    if not match:
        return None

    data = match.groupdict()
    size = data["size"]

    return (
        data["ip"],
        data["time"],
        data["method"],
        data["url"],
        int(data["status"]),
        int(size) if size.isdigit() else 0
    )


@app.route("/", methods=["GET", "POST"])
def index():
    results = None

    if request.method == "POST":
        file = request.files["logfile"]
        filepath = os.path.join(UPLOAD_FOLDER, file.filename)
        file.save(filepath)

        lines = spark.sparkContext.textFile(filepath)
        parsed = lines.map(parse_log).filter(lambda x: x is not None)

        df = spark.createDataFrame(
            parsed,
            ["ip", "time", "method", "url", "status", "size"]
        )

        total_access = df.count()

        top_urls = (
            df.groupBy("url")
            .count()
            .orderBy(desc("count"))
            .limit(10)
            .collect()
        )

        status_counts = (
            df.groupBy("status")
            .count()
            .orderBy("status")
            .collect()
        )

        top_ips = (
            df.groupBy("ip")
            .count()
            .orderBy(desc("count"))
            .limit(10)
            .collect()
        )

        total_bytes = df.selectExpr("sum(size) as total").collect()[0]["total"]

        results = {
            "total_access": total_access,
            "total_bytes": total_bytes,
            "top_urls": top_urls,
            "status_counts": status_counts,
            "top_ips": top_ips,
        }

    return render_template("index.html", results=results)


if __name__ == "__main__":
    app.run(host="0.0.0.0", debug=False)
