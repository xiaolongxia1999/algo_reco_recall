from pathlib import Path
import pandas as pd
def load_parquets(dir_path: str) -> pd.DataFrame:
  p = Path(dir_path)
  files = sorted(p.glob("**/*.parquet"))  # 只要当前目录用 p.glob("*.parquet")
  if not files:
      return pd.DataFrame()
  dfs = [pd.read_parquet(f) for f in files]
  return pd.concat(dfs, axis=0, ignore_index=True)

def main():
  path = '/data/chengliang/algo_reco_recall/data/middle/tag_recall/recall_tag_behavior_tfidf_test/2026-03-31'
  df = load_parquets(path)
  print(df.head())

if __name__ == "__main__":
  main()
