# Windows: Hadoop binaries for Spark

Spark on Windows needs Hadoop's `winutils.exe` and `hadoop.dll`. Place them here to fix:
- `HADOOP_HOME and hadoop.home.dir are unset`
- `UnsatisfiedLinkError: NativeIO$Windows.access0`

## Setup

1. Download from https://github.com/cdarlint/winutils/tree/master/hadoop-3.3.5/bin:
   - `winutils.exe`
   - `hadoop.dll` (required for streaming checkpoint file ops)

2. Save both in this folder:
   ```
   spark/hadoop/bin/winutils.exe
   spark/hadoop/bin/hadoop.dll
   ```

Direct links:
- https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe
- https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll
