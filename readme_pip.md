# IonBus Fast Persist

Fast Persist writes records to a write-ahead log and stores them in
DuckDB. Use `WALDuckDBStorage` to organize data by date or
`CollectionFastPersist` to organize it by collection.

## Installation

Install on Python 3.9 or later. Building from source requires Python 3.11+.

```bash
python -m pip install ionbus-fast-persist
```

See the [Fast Persist guide](https://github.com/ionbus/ionbus_fast_persist#readme)
for examples, crash recovery and Git submodule usage.

## License

MIT License
