
import pandas as pd
import os

folder = "data/raw"

for root, dirs, files in os.walk(folder):
    for file in files:
        if file.endswith(".csv"):
            path = os.path.join(root, file)

            try:
                df = pd.read_csv(path, nrows=5)

                print("\n" + "=" * 60)
                print("FILE:", file)
                print("COLUMNS:", list(df.columns))
                print("DATA TYPES:")
                print(df.dtypes)
                
            except Exception as e:
                print("ERROR:", file , e)
