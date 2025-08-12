import pandas as pd
import os
import threading
import time

outdir = "output"

os.makedirs(outdir, exist_ok=True)

def producer(instance, delay):
  i = 0
  while True:
    df = pd.DataFrame({
      "instance": [instance],
      "id": [i],
      "value": [f"csv - {i} from {instance}"]
    })
    filename = f"{outdir}/{instance}_{i}.csv"
    df.to_csv(filename, index=False)
    print(f"Produced {filename}")
    i += 1
    time.sleep(delay)

threading.Thread(target=producer, args=("instance_1", 3)).start()
threading.Thread(target=producer, args=("instance_2", 4)).start()
threading.Thread(target=producer, args=("instance_3", 5)).start()

while True:
  time.sleep(1)