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
package io.trino.plugin.iceberg.procedure;

import com.google.common.collect.Iterables;
import io.airlift.log.Logger;
import io.trino.spi.connector.ConnectorSession;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotAncestryValidator;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.util.DeleteFileSet;
import org.apache.iceberg.util.ParallelIterable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;

import static io.trino.plugin.iceberg.IcebergMaterializedViewSummary.copyMaterializedViewDependencies;
import static io.trino.plugin.iceberg.IcebergUtil.commit;
import static org.apache.iceberg.actions.RemoveDanglingDeleteFilesAction.readDeleteManifest;

public final class RemoveDanglingDeletes
{
    private static final Logger log = Logger.get(RemoveDanglingDeletes.class);

    private RemoveDanglingDeletes() {}

    /**
     * Removes the delete files that no longer apply to any data file in the current snapshot of the table.
     * If the table changes before the removal is committed, it is retried once with a new scan.
     *
     * @return the number of removed delete files
     */
    public static long removeDanglingDeletes(BaseTable table, ConnectorSession session, ExecutorService icebergScanExecutor)
    {
        try {
            return tryRemoveDanglingDeletes(table, session, icebergScanExecutor);
        }
        catch (ValidationException | CommitFailedException e) {
            log.debug(e, "Failed to remove dangling delete files from table %s, retrying with a new scan", table.name());
            return tryRemoveDanglingDeletes(table, session, icebergScanExecutor);
        }
    }

    private static long tryRemoveDanglingDeletes(BaseTable table, ConnectorSession session, ExecutorService icebergScanExecutor)
    {
        table.refresh();
        Snapshot snapshot = table.currentSnapshot();
        if (snapshot == null) {
            return 0;
        }
        List<ManifestFile> deleteManifests = snapshot.deleteManifests(table.io());
        if (deleteManifests.isEmpty()) {
            return 0;
        }
        Set<DeleteFile> danglingDeletes = findDanglingDeletes(table, snapshot, deleteManifests, icebergScanExecutor);
        if (danglingDeletes.isEmpty()) {
            return 0;
        }

        RewriteFiles rewriteFiles = table.newRewrite()
                .validateFromSnapshot(snapshot.snapshotId())
                .scanManifestsWith(icebergScanExecutor);
        danglingDeletes.forEach(rewriteFiles::deleteFile);
        copyMaterializedViewDependencies(snapshot, rewriteFiles);
        // A delete file that is dangling in the scanned snapshot may apply to data files in another one,
        // where removing it would bring deleted rows back
        rewriteFiles.validateWith(new SnapshotAncestryValidator()
        {
            @Override
            public boolean validate(Iterable<Snapshot> snapshots)
            {
                Iterator<Snapshot> iterator = snapshots.iterator();
                return iterator.hasNext() && iterator.next().snapshotId() == snapshot.snapshotId();
            }

            @Override
            public String errorMessage()
            {
                return "Current snapshot is no longer " + snapshot.snapshotId();
            }
        });
        commit(rewriteFiles, session);
        return danglingDeletes.size();
    }

    private static Set<DeleteFile> findDanglingDeletes(BaseTable table, Snapshot snapshot, List<ManifestFile> deleteManifests, ExecutorService icebergScanExecutor)
    {
        // Deletion vectors can share a Puffin file, and Iceberg deletes the whole file once a snapshot that removed any of
        // them expires. Dangling deletion vectors are therefore kept as long as a live one is in the same file.
        // TODO https://github.com/trinodb/trino/issues/31474 compare DeleteFileKey instead of location after upgrading Iceberg
        Set<String> referencedLocations = new HashSet<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan()
                .useSnapshot(snapshot.snapshotId())
                .planWith(icebergScanExecutor)
                .planFiles()) {
            tasks.forEach(task -> task.deletes().forEach(deleteFile -> referencedLocations.add(deleteFile.location())));
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }

        Set<DeleteFile> danglingDeletes = DeleteFileSet.create();
        try (CloseableIterable<DeleteFile> deleteFiles = new ParallelIterable<>(
                Iterables.transform(deleteManifests, manifest -> readDeleteManifest(manifest, table.io(), table.specs())),
                icebergScanExecutor)) {
            for (DeleteFile deleteFile : deleteFiles) {
                if (!referencedLocations.contains(deleteFile.location())) {
                    danglingDeletes.add(deleteFile);
                }
            }
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return danglingDeletes;
    }
}
