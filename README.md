# Spark SQL on the Simpsons Dataset

Spark SQL exercise using PySpark in a Jupyter notebook, run on the Kaggle Simpsons dataset.

- `simpsons_sparksql.ipynb` – the notebook, with all queries and outputs
- `ANSWERS.md` – the answers page: code and results for each question

## Environment

- Windows 11
- JDK 21 (Eclipse Temurin), with `JAVA_HOME` set
- Python 3.13
- PySpark installed with pip (no separate Spark installation, so `SPARK_HOME` is not needed)

## Windows-specific setup

The notebook begins with these lines:

```python
import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"
```

and the session is created with `.config("spark.driver.host", "localhost")`.

The computer's hostname contains an underscore, which is not valid in a URI host. Without these settings, Spark fails at startup with `Invalid Spark URL`. Pointing Spark to `localhost` fixes this.

## Data

The CSV files are not included in this repository. To run the notebook, download them from
https://www.kaggle.com/prashant111/the-simpsons-dataset
and extract them to `C:/pyspark/simpsons/`.
