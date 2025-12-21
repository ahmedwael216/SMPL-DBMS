# SMPL-DBMS

A small database engine written in Java with support for Octree indices and an
SQL front-end (ANTLR-based).

## Functionalities

1. Creating tables with typed columns, primary (clustering) key and min/max ranges
2. Inserting, updating and deleting tuples (page-based storage with overflow handling)
3. Searching linearly, by clustering key, or through Octree indices
4. Creating Octree indices on demand and using them where applicable
5. Parsing and executing a subset of SQL (`CREATE TABLE`, `CREATE INDEX`, `INSERT`,
   `UPDATE`, `DELETE`, `SELECT`)
6. CSV metadata per table and Java-serialized table/page persistence

## Tech

**Language:** Java 11

**Build:** Maven

**Testing:** JUnit 5

**Parsing:** ANTLR 4 (SQLite grammar)

**Design Patterns:** Prototype, Strategy, Facade

## Project structure

```
src/main/java/DB/                  # Public API and facades
  DBApp, Table, TablePersistence, SQLParser, SQLTerm, DBAppException
  Record, Page, DBVector, Node, Point3D, DimRange
  LinearSearch, ClusteringKeySearch, OctTreeIndexSearch, SearchStrategy
src/main/java/DB/config/           # ConfigStore (DBApp.config handling)
src/main/java/DB/types/            # TypeRegistry (validation/parsing/ranges)
src/main/java/DB/metadata/         # MetadataTable + ColumnMetadata (OpenCSV)
src/main/java/DB/storage/          # TableLayout, Serializer, PageStore, TableRepository
src/main/java/DB/index/            # IndexManager
src/main/java/DB/query/            # QueryExecutor, SetOperations
src/main/java/grammar/             # Generated ANTLR SQLite lexer/parser
```

## Build & Test

```bash
mvn compile
mvn test
```

Tests use isolated temporary database directories (via the `smpl.db.dir`
system property), so they do not touch `src/main/resources`.

## Usage

`DBApp` is the main entry point:

```java
DBApp db = new DBApp();
db.createTable("student", "id", columnTypes, minimums, maximums);
db.insertIntoTable("student", columnValues);
db.createIndex("student", new String[]{"id", "name", "gpa"});
Iterator results = db.selectFromTable(terms, operators);
```

SQL statements can be executed through `db.parseSQL(new StringBuffer(sql))`.

## Authors

- [Ahmed Wael](https://github.com/ahmedwael216)
- [Amir Awad](https://github.com/amir-awad)
- [John Fayez](https://github.com/john-roufaeil)
- [Omar Mohamed](https://github.com/OmarMUhammed03)
- [Ibrahim Soltan](https://github.com/Ibrahim-Soltan)


## License
[![MIT License](https://img.shields.io/badge/License-MIT-green.svg)](https://choosealicense.com/licenses/mit/)
