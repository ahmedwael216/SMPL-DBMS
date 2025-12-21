package DB;

import DB.config.ConfigStore;
import DB.storage.TableLayout;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class QueryAndRegressionTest {
    private static Path testDbDir;
    private static DBApp db;

    @BeforeAll
    static void setUp() throws IOException {
        testDbDir = Files.createTempDirectory("smpl-query-test-");
        System.setProperty(DBApp.DB_DIRECTORY_PROPERTY, testDbDir.toString());
        TableLayout layout = new TableLayout(testDbDir.toFile());
        new ConfigStore(layout.configFile()).createDefaults("test", 2, 3);
        db = new DBApp();
    }

    @BeforeEach
    void cleanDatabase() throws IOException {
        if (Files.exists(testDbDir)) {
            try (Stream<Path> paths = Files.walk(testDbDir)) {
                paths.sorted(Comparator.reverseOrder())
                        .filter(path -> !path.equals(testDbDir))
                        .map(Path::toFile)
                        .forEach(java.io.File::delete);
            }
        }
        TableLayout layout = new TableLayout(testDbDir.toFile());
        new ConfigStore(layout.configFile()).createDefaults("test", 2, 3);
        db = new DBApp();
    }

    @AfterAll
    static void tearDown() throws IOException {
        System.clearProperty(DBApp.DB_DIRECTORY_PROPERTY);
        DBApp.maxEntriesCountNode = 4;
        DBApp.maxRecordsCountPage = 200;
        try (Stream<Path> paths = Files.walk(testDbDir)) {
            paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(java.io.File::delete);
        }
    }

    private void createStudentTable() throws DBAppException {
        Hashtable<String, String> types = new Hashtable<>();
        types.put("id", "java.lang.Integer");
        types.put("name", "java.lang.String");
        types.put("gpa", "java.lang.Double");
        types.put("birthday", "java.util.Date");
        Hashtable<String, String> min = new Hashtable<>();
        min.put("id", "0");
        min.put("name", "A");
        min.put("gpa", "0.0");
        min.put("birthday", "1990-01-01");
        Hashtable<String, String> max = new Hashtable<>();
        max.put("id", "1000");
        max.put("name", "zzzzzzzzzzzzz");
        max.put("gpa", "5.0");
        max.put("birthday", "2023-04-30");
        db.createTable("student", "id", types, min, max);
    }

    private void insertStudents(int count) throws Exception {
        SimpleDateFormat formatter = new SimpleDateFormat("yyyy-MM-dd");
        for (int i = 0; i < count; i++) {
            Hashtable<String, Object> row = new Hashtable<>();
            row.put("id", i);
            row.put("name", "Ahmed" + i);
            row.put("gpa", i * 0.5);
            row.put("birthday", formatter.parse("2000-01-01"));
            db.insertIntoTable("student", row);
        }
    }

    private SQLTerm term(String column, String operator, Object value) {
        SQLTerm term = new SQLTerm();
        term._strTableName = "student";
        term._strColumnName = column;
        term._strOperator = operator;
        term._objValue = value;
        return term;
    }

    private List<Record> select(SQLTerm[] terms, String[] operators) throws DBAppException {
        List<Record> result = new ArrayList<>();
        Iterator iterator = db.selectFromTable(terms, operators);
        while (iterator.hasNext()) {
            result.add((Record) iterator.next());
        }
        return result;
    }

    @Test
    void selectSupportsAndPrecedenceOverOrAndIndexSearch() throws Exception {
        createStudentTable();
        insertStudents(10);
        db.createIndex("student", new String[]{"id", "name", "gpa"});

        List<Record> result = select(
                new SQLTerm[]{term("gpa", ">=", 1.5), term("id", "<", 4), term("id", "=", 9)},
                new String[]{"AND", "OR"});
        assertEquals(2, result.size());
        assertEquals(3, result.get(0).getPrimaryKey());
        assertEquals(9, result.get(1).getPrimaryKey());

        List<Record> indexed = select(
                new SQLTerm[]{term("id", ">=", 2), term("id", "<=", 4), term("name", "=", "Ahmed3"), term("gpa", "=", 1.5)},
                new String[]{"AND", "AND", "AND"});
        assertEquals(1, indexed.size());
        assertEquals(3, indexed.get(0).getPrimaryKey());
    }

    @Test
    void strictLowerBoundExcludesBoundaryValueThroughIndex() throws Exception {
        createStudentTable();
        insertStudents(10);
        db.createIndex("student", new String[]{"id", "name", "gpa"});

        List<Record> none = select(
                new SQLTerm[]{term("id", ">", 4), term("name", "=", "Ahmed4"), term("gpa", "=", 2.0)},
                new String[]{"AND", "AND"});
        assertTrue(none.isEmpty());

        List<Record> one = select(
                new SQLTerm[]{term("id", ">=", 4), term("name", "=", "Ahmed4"), term("gpa", "=", 2.0)},
                new String[]{"AND", "AND"});
        assertEquals(1, one.size());
        assertEquals(4, one.get(0).getPrimaryKey());
    }

    @Test
    void updateMergesUnspecifiedColumnsAndKeepsIndexConsistent() throws Exception {
        createStudentTable();
        insertStudents(6);
        db.createIndex("student", new String[]{"id", "name", "gpa"});

        Hashtable<String, Object> update = new Hashtable<>();
        update.put("gpa", 4.0);
        db.updateTable("student", "3", update);

        List<Record> updated = select(
                new SQLTerm[]{term("id", "=", 3), term("gpa", "=", 4.0)},
                new String[]{"AND"});
        assertEquals(1, updated.size());
        Table table = DBApp.getTable("student");
        int nameIndex = SearchStrategy.getColIndex(table.getKeys(), "name");
        assertNotNull(updated.get(0).getItem(nameIndex));
        assertTrue(updated.get(0).getItem(nameIndex).toString().startsWith("Ahmed"));

        List<Record> oldValue = select(
                new SQLTerm[]{term("id", "=", 3), term("gpa", "=", 1.5)},
                new String[]{"AND"});
        assertTrue(oldValue.isEmpty());
    }

    @Test
    void deletingWholePageShiftsIndexReferences() throws Exception {
        createStudentTable();
        insertStudents(6);
        db.createIndex("student", new String[]{"id", "name", "gpa"});

        Hashtable<String, Object> delete2 = new Hashtable<>();
        delete2.put("id", 2);
        db.deleteFromTable("student", delete2);
        Hashtable<String, Object> delete3 = new Hashtable<>();
        delete3.put("id", 3);
        db.deleteFromTable("student", delete3);

        List<Record> found = select(
                new SQLTerm[]{term("id", "=", 5)},
                new String[]{});
        assertEquals(1, found.size());
        assertEquals(5, found.get(0).getPrimaryKey());
        assertEquals(4, db.getTableLength("student"));
    }

    @Test
    void sqlSelectParsesAndExecutes() throws Exception {
        createStudentTable();
        insertStudents(6);
        StringBuffer sql = new StringBuffer("SELECT * FROM student WHERE id >= 4 AND gpa = 2.0");
        Iterator iterator = db.parseSQL(sql);
        assertNotNull(iterator);
        List<Record> result = new ArrayList<>();
        while (iterator.hasNext()) {
            result.add((Record) iterator.next());
        }
        assertEquals(1, result.size());
        assertEquals(4, result.get(0).getPrimaryKey());
    }

    @Test
    void nodeCapacityIsPerInstance() throws DBAppException {
        DBApp.maxEntriesCountNode = 4;
        Node<Integer> first = new Node<>(0, 0, 0, 8, 8, 8);
        for (int i = 1; i <= 4; i++) {
            first.insert(new Point3D<>(i, i, i), i);
        }
        assertNull(first.getChildren());

        DBApp.maxEntriesCountNode = 2;
        try {
            Node<Integer> second = new Node<>(0, 0, 0, 8, 8, 8);
            second.insert(new Point3D<>(1, 1, 1), 1);
            second.insert(new Point3D<>(2, 2, 2), 2);
            second.insert(new Point3D<>(3, 3, 3), 3);
            assertNotNull(second.getChildren());
            assertNull(first.getChildren());
        } finally {
            DBApp.maxEntriesCountNode = 4;
        }
    }

    @Test
    void pointReferenceRemovalAndShift() {
        Point3D<Integer> point = new Point3D<>(1, 1, 1);
        point.addReference(0);
        point.addReference(2);
        point.removeReference(0);
        assertFalse(point.getReferences().contains(0));
        assertTrue(point.getReferences().contains(2));

        point.shiftReferencesAfterDeletion(1);
        assertTrue(point.getReferences().contains(1));
        assertFalse(point.getReferences().contains(2));
    }
}
