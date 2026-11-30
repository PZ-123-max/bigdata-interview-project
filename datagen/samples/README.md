# 这是什么

从 `datagen/gen_ecommerce.py` 的产出里各截前 N 行，**故意提交进仓库**。

原因：`datagen/out/` 整个目录被 ignore 了（数据 200MB+，不该进 Git），
但新人（或者三个月后的你）clone 下来会不知道数据长什么样。

所以留三份小样本：

| 文件 | 行数 | 说明 |
|---|---|---|
| `orders_sample.csv` | 300 | 前 300 条订单，**脏特征自然包含在里面** |
| `users_sample.csv` | 50 | 前 50 个用户 |
| `products_sample.csv` | 50 | 前 50 个商品 |

## 怎么用

```powershell
# 直接用 Python 看一眼
python -c "import pandas as pd; print(pd.read_csv('datagen/samples/orders_sample.csv').head())"
```

## 注意

- 这些是**快照**，SEED 和参数变了不会自动更新。
  你改了 `gen_ecommerce.py` 之后重新生成一次：
  ```powershell
  python scripts/make_samples.py
  ```
- 300 行里能覆盖到哪些脏特征不确定（0.3% 的整行重复可能一条都没有）。
  **验证脏特征请用完整的 `datagen/out/orders.csv`，不要用样本。**
