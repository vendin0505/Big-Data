import pandas as pd
import glob

all_df = [pd.read_csv(f) for f in glob.glob("csv/*.csv")]

df = pd.concat(all_df, ignore_index=True)

df['dt_sort'] = pd.to_datetime(df['time'], utc=True)

df = df.sort_values(by=['dt_sort', 'instrument'], ascending=[True, True])

df = df.drop_duplicates(subset=['instrument', 'time']).drop(columns=['dt_sort'])
df = df.reset_index(drop=True)

df.to_csv("oanda_dataset.csv", index=False)
print(f"{len(df)}")
