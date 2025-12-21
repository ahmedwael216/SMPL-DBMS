# SMPL-DBMS

A lightweight, disk-backed relational database engine written in Java. It
supports typed tables with a clustering key, paged storage with overflow
handling, three-dimensional Octree indices, a programmatic query API, and an
ANTLR-based SQL front-end.

## Features

- Tables with typed columns, a clustering (primary) key, and per-column
  minimum/maximum ranges
- `INSERT`, `UPDATE`, and `DELETE` with page-based storage and overflow pages
- `SELECT` through the API or SQL with `AND`, `OR`, and `XOR` operators
- Linear search, clustering-key search, and Octree index search
- Octree index creation on any three columns, with index maintenance across
  insert, update, delete, and page renumbering
- CSV table metadata managed with OpenCSV
- Java-serialized table and page persistence
- Isolated configuration via `DBApp.config`
- JUnit 5 test suite with temporary per-test database directories

## Tech Stack

- **Language:** Java 11
- **Build:** Maven
- **Testing:** JUnit 5
- **SQL parsing:** ANTLR 4 using the SQLite grammar
- **Metadata CSV:** OpenCSV 4.1
- **Patterns:** Facade, Strategy, Prototype

## Architecture

| Package | Responsibility |
|---|---|
| `DB` | Public API and core domain types: `DBApp`, `Table`, `TablePersistence`, `SQLParser`, `SQLTerm`, `DBAppException`, `Record`, `Page`, `DBVector`, `Node`, `Point3D`, `DimRange`, and search strategies |
| `DB.config` | `ConfigStore`: reads/writes `DBApp.config` and per-table page counts |
| `DB.types` | `TypeRegistry`: type normalization, parsing, validation, range operations, and midpoints |
| `DB.metadata` | `MetadataTable` and `ColumnMetadata`: table schema metadata in `metadata.csv` |
| `DB.storage` | `TableLayout`, `Serializer`, `PageStore`, `TableRepository`: paths, serialization, page operations, and table persistence |
| `DB.index` | `IndexManager`: inserts, removes, and updates Octree points and shifts page references |
| `DB.query` | `QueryExecutor` and `SetOperations`: query planning, index selection, and set algebra |
| `grammar` | Generated ANTLR SQLite lexer/parser classes |

### Query execution

`QueryExecutor` splits a query into conjunction groups using the precedence
`AND` over `OR`/`XOR`. Inside each group:

1. If all three columns of an Octree index are constrained by an indexable
   operator (`=`, `>`, `>=`, `<`, `<=`), the index is used to fetch only the
   candidate pages.
2. Otherwise each term is evaluated independently: clustering-key terms use
   `ClusteringKeySearch` and other terms use `LinearSearch`.
3. Results are combined with set operations and de-duplicated.

An Octree index is defined on exactly three columns. Its points carry page
references, and page deletion renumbers references so the index remains
consistent after compaction.

### Storage layout

```
<database-dir>/
  DBApp.config
  <table-name>/
    metadata.csv
    <table-name>.ser        # serialized Table (schema, rows count, indices)
    0.ser                   # serialized Page 0
    1.ser                   # serialized Page 1
    ...
```

`DBApp.config` stores the database name, default page capacity
(`maximumNumberOfRows`, default `200`), Octree node capacity
(`maxEntriesCountNode`, default `4`), and the current page count for each
registered table (`<table>TablePages`).

`metadata.csv` always has the following columns:

```
TableName,ColumnName,ColumnType,ClusteringKey,IndexName,IndexType,min,max
```

### Caching and persistence

Every mutating `DBApp` operation writes the affected page and table files
immediately. Loaded tables are cached per `DBApp` instance, so repeated queries
avoid deserializing the table and its Octree index on every call. Create a new
`DBApp` instance to force a fresh read from disk or to observe external file
changes.

## Supported Types

| SQL / API type | Normalized Java type | Notes |
|---|---|---|
| `INT`, `INTEGER`, `java.lang.Integer` | `java.lang.Integer` | Minimum/maximum values must be valid integers |
| `DOUBLE`, `java.lang.Double` | `java.lang.Double` | Minimum/maximum values must be valid doubles |
| `VARCHAR`, `STRING`, `java.lang.String` | `java.lang.String` | Values must lie within the declared string range |
| `DATE`, `java.util.Date` | `java.util.Date` | API date format is `yyyy-MM-dd`; dates are parsed strictly |

Every column must define a minimum and maximum value, and all inserted or
updated values are validated against those bounds.

## Build and Test

```bash
mvn compile
mvn test
```

Tests use isolated temporary database directories via the `smpl.db.dir` system
property, so running the suite does not modify `src/main/resources`. The
current suite contains 84 tests (one pre-existing disabled test in
`DBVectorTest`).

## Usage

### Database location

By default the database directory is `src/main/resources`. Override it before
constructing `DBApp`:

```java
System.setProperty(DBApp.DB_DIRECTORY_PROPERTY, "/path/to/database");
DBApp db = new DBApp();
```

### Programmatic API

```java
import DB.DBApp;
import DB.SQLTerm;

import java.util.Hashtable;
import java.util.Iterator;

Hashtable<String, String> types = new Hashtable<>();
types.put("id", "java.lang.Integer");
types.put("name", "java.lang.String");
types.put("gpa", "java.lang.Double");
types.put("birthday", "java.util.Date");

Hashtable<String, String> mins = new Hashtable<>();
mins.put("id", "1");
mins.put("name", "A");
mins.put("gpa", "0.0");
mins.put("birthday", "1990-01-01");

Hashtable<String, String> maxs = new Hashtable<>();
maxs.put("id", "10000");
maxs.put("name", "zzzzzzzzzzzzzzzz");
maxs.put("gpa", "4.0");
maxs.put("birthday", "2030-01-01");

DBApp db = new DBApp();
db.createTable("student", "id", types, mins, maxs);

Hashtable<String, Object> row = new Hashtable<>();
row.put("id", 1);
row.put("name", "Ahmed");
row.put("gpa", 3.5);
row.put("birthday", new java.text.SimpleDateFormat("yyyy-MM-dd").parse("2000-01-01"));
db.insertIntoTable("student", row);

db.createIndex("student", new String[]{"name", "gpa", "birthday"});

SQLTerm name = new SQLTerm();
name.setTableName("student");
name.setColumnName("name");
name.setOperator("=");
name.setValue("Ahmed");

SQLTerm gpa = new SQLTerm();
gpa.setTableName("student");
gpa.setColumnName("gpa");
gpa.setOperator(">");
gpa.setValue(3.0);

SQLTerm birthday = new SQLTerm();
birthday.setTableName("student");
birthday.setColumnName("birthday");
birthday.setOperator("=");
birthday.setValue(new java.text.SimpleDateFormat("yyyy-MM-dd").parse("2000-01-01"));

Iterator results = db.selectFromTable(
        new SQLTerm[]{name, gpa, birthday},
        new String[]{"AND", "AND"});
```

`SQLTerm` operators are `=`, `!=`, `>`, `>=`, `<`, and `<=`. Programmatic
queries accept `AND`, `OR`, and `XOR`; `AND` binds tighter than `OR` and `XOR`.

### SQL front-end

SQL statements are parsed with ANTLR and executed through `DBApp.parseSQL`:

```java
StringBuffer sql = new StringBuffer(
        "SELECT * FROM student WHERE gpa >= 3.0 AND gpa <= 4.0");
Iterator results = db.parseSQL(sql);
```

Supported statements:

```sql
CREATE TABLE student (
    id INT PRIMARY KEY,
    name VARCHAR(50),
    gpa DOUBLE,
    birthday DATE
);

CREATE INDEX idx_student ON student (name, gpa, birthday);

INSERT INTO student (id, name, gpa, birthday)
VALUES (1, 'Ahmed', 3.5, '2000-01-01');

UPDATE student SET gpa = 3.8 WHERE id = 1;

DELETE FROM student WHERE id = 1 AND name = 'Ahmed';

SELECT * FROM student WHERE name = 'Ahmed' AND gpa > 3.0;
```

SQL limitations:

- `CREATE TABLE` requires a `PRIMARY KEY` column; SQL types are `INT`, `DOUBLE`,
  `DATE`, `VARCHAR`, and `STRING`.
- `CREATE INDEX` requires exactly three columns.
- `UPDATE` identifies the row by its clustering key (`WHERE <key> = <value>`).
- `DELETE` supports equality conditions joined by `AND`; `OR` and `XOR` are
  rejected.
- `SELECT` supports comparison conditions joined by `AND`/`OR`.
- `JOIN` and `LIMIT` are not supported.

## Performance Notes

Because an indexed query only reads candidate pages instead of scanning every
page for every predicate, its benefit grows with table size. In a local
benchmark using 100-row pages and a selective three-column equality query:

| Rows (pages) | Linear scan | Octree index | Speedup |
|---|---|---|---|
| 1,000 (10) | ~47 ms/query | ~1.8 ms/query | ~26x |
| 5,000 (50) | ~236 ms/query | ~1.8 ms/query | ~131x |

These numbers assume a warm table cache within one `DBApp` instance. The first
cold query after opening an indexed table also pays the cost of deserializing
the cached table and its Octree index.

## Project Structure

```
src/main/java/DB/                  # Public API, domain model, search strategies
src/main/java/DB/config/           # DBApp.config handling
src/main/java/DB/types/            # Type parsing, validation, range math
src/main/java/DB/metadata/         # metadata.csv and column metadata
src/main/java/DB/storage/          # Paths, serialization, pages, table repository
src/main/java/DB/index/            # Octree index maintenance
src/main/java/DB/query/            # Query execution and set operations
src/main/java/grammar/             # Generated ANTLR SQLite parser/lexer
src/test/java/DB/                  # JUnit 5 tests
pom.xml                            # Maven build configuration
```

## Authors

- [Ahmed Wael](https://github.com/ahmedwael216)
- [Amir Awad](https://github.com/amir-awad)
- [John Fayez](https://github.com/john-roufaeil)
- [Omar Mohamed](https://github.com/OmarMUhammed03)
- [Ibrahim Soltan](https://github.com/Ibrahim-Soltan)

## License

[![MIT License](https://img.shields.io/badge/License-MIT-green.svg)](https://choosealicense.com/licenses/mit/)
