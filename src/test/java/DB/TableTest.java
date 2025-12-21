package DB;

import DB.storage.TableLayout;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.Hashtable;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TableTest {
    private static Path dbDir;
    private static DBApp db;

    @BeforeAll
    static void setUp() throws IOException {
        dbDir = Files.createTempDirectory("smpl-table-test-");
        System.setProperty(DBApp.DB_DIRECTORY_PROPERTY, dbDir.toString());
        db = new DBApp();
    }

    @AfterAll
    static void tearDown() throws IOException {
        System.clearProperty(DBApp.DB_DIRECTORY_PROPERTY);
        try (Stream<Path> paths = Files.walk(dbDir)) {
            paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(java.io.File::delete);
        }
    }

    @Test
    void testConfigHasPageSize() throws IOException {
        Path configPath = new TableLayout(DBApp.currentDBFile).configFile().toPath();
        assertTrue(Files.exists(configPath), "No config file found");
        List<String> lines = Files.readAllLines(configPath);
        assertTrue(lines.stream().anyMatch(line -> line.toLowerCase().contains("maximumnumberofrows")),
                "No page size found in config file");
    }

    @Test
    void testMetadataFileExistsForTable() throws IOException, DBAppException {
        String tableName = "Student";
        Hashtable<String, String> types = new Hashtable<>();
        types.put("id", "java.lang.Integer");
        types.put("name", "java.lang.String");
        Hashtable<String, String> min = new Hashtable<>();
        min.put("id", "0");
        min.put("name", "A");
        Hashtable<String, String> max = new Hashtable<>();
        max.put("id", "1000");
        max.put("name", "zzzz");

        Table table = new Table(tableName, "id", types, min, max);
        Path metadataPath = new TableLayout(DBApp.currentDBFile).metadataFile(tableName).toPath();
        assertTrue(Files.exists(metadataPath), "No metadata file found");
        List<String> lines = Files.readAllLines(metadataPath);
        assertEquals(3, lines.size());
        assertEquals(tableName, table.getName());
    }
}
