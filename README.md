Task 1 start command:

```bash
python async_sort_files.py --source "/path/to/src" --output "/path/to/dst" -v --workers 16
```

Task 2 start command:

```bash
python mapreduce_top_words.py \
  --url "https://www.gutenberg.org/files/98/98-0.txt" \
  --top 10 \
  --workers 8 \
  --output "chart.png"

```
