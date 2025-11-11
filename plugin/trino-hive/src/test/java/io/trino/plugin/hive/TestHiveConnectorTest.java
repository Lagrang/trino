/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.plugin.hive;

import alluxio.util.io.FileUtils;
import com.google.common.collect.Multimaps;
import io.trino.filesystem.local.LocalFileSystemFactory;
import io.trino.metastore.Column;
import io.trino.metastore.Database;
import io.trino.metastore.HiveType;
import io.trino.metastore.PrincipalPrivileges;
import io.trino.metastore.Storage;
import io.trino.metastore.Table;
import io.trino.plugin.hive.metastore.file.FileHiveMetastore;
import io.trino.plugin.hive.metastore.file.FileHiveMetastoreConfig;
import io.trino.spi.NodeVersion;
import io.trino.testing.QueryRunner;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static io.trino.testing.TestingNames.randomNameSuffix;

public class TestHiveConnectorTest
        extends BaseHiveConnectorTest
{
    @Override
    protected QueryRunner createQueryRunner()
            throws Exception
    {
        return createHiveQueryRunner(HiveQueryRunner.builder());
    }

    @Test
    public void testPredicatePushdownWithLambdaExpression()
    {
        String table = "test_predicate_pushdown_" + randomNameSuffix();

        assertUpdate(
                """
                CREATE TABLE %s (v, k)
                WITH (partitioned_by = ARRAY['k'])
                AS (VALUES ('value', 'key'))
                """.formatted(table),
                1);

        try {
            assertQuery(
                    """
                    SELECT *
                    FROM %s
                    WHERE k = 'key' AND regexp_replace(v, '(.*)', x -> x[1]) IS NOT NULL
                    """.formatted(table),
                    "VALUES ('value', 'key')");
        }
        finally {
            assertUpdate("DROP TABLE " + table);
        }
    }

    @Test
    public void testParallelTableReadAndWrite()
            throws IOException, ExecutionException, InterruptedException
    {
        NodeVersion nodeVersion = new NodeVersion("1");
        FileHiveMetastoreConfig config = new FileHiveMetastoreConfig();
        Path basePath = Files.createTempDirectory("hive_metastore_test");
        LocalFileSystemFactory fsFactory = new LocalFileSystemFactory(basePath);
        String catalogDirectory = "file://" + basePath.toString();
        config.setCatalogDirectory(catalogDirectory);
        FileHiveMetastore tmpMetastore = new FileHiveMetastore(nodeVersion, fsFactory, false, config);

        String databaseName = "test_db";
        PrincipalPrivileges privileges = new PrincipalPrivileges(Multimaps.forMap(Map.of()), Multimaps.forMap(Map.of()));

        tmpMetastore.createDatabase(new Database(databaseName, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), Map.of()));
        var futures = new ArrayList<CompletableFuture<?>>();
        ExecutorService executor = Executors.newCachedThreadPool();
        for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
            int j = i;
            var fut = CompletableFuture.runAsync(() -> {
                FileHiveMetastore metastore = new FileHiveMetastore(nodeVersion, fsFactory, false, config);
                int numTables = 100;
                for (int l = 0; l < numTables; l++) {
                    String tableName = "table_" + (j * numTables + l);
                    Storage storage = new Storage(
                            HiveStorageFormat.PARQUET.toStorageFormat(),
                            Optional.of(catalogDirectory + "/" + databaseName + "/" + tableName),
                            Optional.empty(),
                            false,
                            Collections.emptyMap());
                    metastore.createTable(new Table(databaseName, tableName, Optional.empty(), TableType.MANAGED_TABLE.name(), storage,
                            List.of(new Column("c1", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("c2", HiveType.HIVE_INT, Optional.empty(), Map.of()),
                                    new Column("c3", HiveType.HIVE_STRING, Optional.empty(), Map.of())),
                            List.of(), Map.of(), Optional.empty(), Optional.empty(), OptionalLong.empty()), privileges);
                }
            }, executor);
            futures.add(fut);
        }
        for (int i = 0; i < Runtime.getRuntime().availableProcessors(); i++) {
            var fut = CompletableFuture.runAsync(() -> {
                FileHiveMetastore metastore = new FileHiveMetastore(nodeVersion, fsFactory, false, config);
                for (int j = 0; j < 100; j++) {
                    metastore.getTables(databaseName);
                }
            }, executor);
            futures.add(fut);
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();
        FileUtils.deletePathRecursively(basePath.toString());
    }
}
