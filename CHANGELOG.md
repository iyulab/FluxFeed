# Changelog

All notable changes to FluxFeed are documented here.
Follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) conventions. FluxFeed is pre-1.0, so a minor
version may contain breaking changes; they are listed under **Breaking**.

Releases before 0.28.0 predate this file — see the git history.

## [0.70.0] - 2027-01-02

### Changed
- **Breaking (observed output): comments on Excel cells are indexed again (FileFlux 0.82).** A cell's comment follows its value in the text:
  `pump [Comment: replaced in 2021]`. Files extracted with FluxFeed 0.65.1 or later lack them. Migration: refresh workbooks that have comments with re-extraction.

### Fixed
- **A stopping host no longer starts the job that waits behind the running one.** When the running job ended first on the cancellation, the next job could
  start with a token that was already cancelled. It is left in the queue and resumes on the next start.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.81.0 -> 0.82.0.

## [0.69.0] - 2027-01-01

### Added
- **`FileVaultOptions.IncludeHiddenContent` indexes what an Office document hides** (text, sheets, rows, columns, slides). Off by default, as before: hidden
  content is left out and its amount is in the extraction hints. Refresh with re-extraction to apply a change to stored entries.

### Changed
- **Breaking (observed result): the text of a file that is gone is no longer searched.** With the default options a sync kept such an entry and `SearchAsync`
  went on returning its text like any other. `SearchAsync` and `FindSimilarEntriesAsync` now leave out entries marked `SyncStatus.SourceDeleted`, and entries
  being removed, before the legs run. The index rows stay, so a file that comes back is found after the next sync without being embedded again.
  Migration: set `IncludeDeletedSources` on the search options to get them as before.
- **Breaking (observed output): what is read from Excel files and where English text is cut changes (FileFlux 0.81).** A hidden row no longer drops its whole
  sheet, rows that a filter leaves out of view are indexed, hidden columns are left out like hidden rows, and an English sentence that ends with a bracket, a
  quote or `%` ends there. Migration: refresh with re-extraction; set `IncludeHiddenContent` to index hidden sheets, rows and columns.

### Fixed
- **A restart no longer removes entries whose source file was missing.** On start the queue worker queued the removal of every entry marked
  `SyncStatus.SourceDeleted`, with `AutoCleanupOrphans` off too and for a share that was only disconnected. Now only a sync with `AutoCleanupOrphans`, or
  `CleanupOrphanedEntriesAsync`, removes them.
- **Entries of a watched folder that cannot be read or is empty are no longer marked `SourceDeleted`**, and a sync marks entries outside every watched folder
  whose file is gone, and clears the mark when the file is back.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.80.0 -> 0.81.0.

## [0.68.1] - 2027-01-01

### Fixed
- **A host that stops ends the jobs in flight at once.** `VaultBackgroundService.StopAsync` waited for running jobs before it cancelled them, and the loop went
  on starting new ones meanwhile, so a stop during a large file took the whole shutdown budget. 0.68.0 was meant to end that wait and did not. Jobs are
  now cancelled first; one that was running stays in the queue and resumes from its last stored chunk on the next start, where a short one used to be finished
  before the stop. Tenant vaults (`VaultFactory`) already stopped this way.
- **A removal cancelled by a stop is no longer recorded as a failed one**, and a cancelled extraction or chunking is no longer logged as an error.

### Dependencies
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.33.0 -> 0.34.0.

## [0.68.0] - 2027-01-01

### Added
- **FluxIndex's `HeadingEmbeddingService` works with a vault.** With `services.AddHeadingEmbedding()` after the embedder, each chunk is embedded with its title and
  headings while the stored text stays the chunk. Turning it on is another embedding identity, so the next sync re-embeds the stored text.

### Changed
- **Breaking by observation: chunks carry the document's own title.** `title` (and `doc_title`) is set for a file whose properties, HTML `title` or only level-1
  heading name one, not only for Markdown with a `title` in its front matter. The keyword index scores `title` by default. **Migration**: none needed in code; files
  extracted before get it with a new extraction.
- **Breaking by observation: chunks are cut at better places (FileFlux 0.80).** A chunk no longer ends inside a word or right after the number of a list item.
  **Migration**: extract and index once more; `FileVaultOptions.Reextraction` does it on refresh, and one pass brings this and the titles.

### Fixed
- **A job on a very large text ends soon after it is cancelled (FileFlux 0.80).** Chunking did not look at the token, so a host that stopped meanwhile waited
  out its whole shutdown budget. Korean texts of millions of characters are now chunked in seconds.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.122.0 -> 0.124.0, `FluxIndex.Storage.SQLite` 0.122.0 -> 0.124.0, `FileFlux` 0.79.0 -> 0.80.0.

## [0.67.0] - 2026-12-31

### Added
- **The front matter of a Markdown file is on the entry and on every chunk.** `VaultEntry.DocumentProperties` holds each key with its values; a chunk carries
  them as `doc_<key>` (`kind: weekly` is `doc_kind`), so searches can filter by them. `title` is also written as `title`, which the keyword index scores by
  default. Files extracted before need a new extraction; `FileVaultOptions.Reextraction` does it on refresh.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.119.0 -> 0.122.0, `FluxIndex.Storage.SQLite` 0.119.0 -> 0.122.0, `FileFlux` 0.77.0 -> 0.79.0.

## [0.66.0] - 2026-12-29

### Fixed
- **Renaming, deleting or moving a folder inside a watched folder reaches the vault.** The watcher did not listen for folder
  names: after a rename the entries stayed at the old path, although the README promised `MoveFolderAsync`. A folder that is
  deleted or moved away removes its entries, one that is moved in is memorized file by file. A folder move that is refused for a
  file with a queued job is retried like a single file's.
- **Changes the watcher missed are caught up.** When many files change at once the system drops events; the folder is now
  compared with the vault once after such an error. Before, those files waited for the next `SyncAsync`.
- **The user's git settings no longer stop the vault.** With commit signing or a shared commit hook in the global git
  configuration every commit failed, and with it the indexing; a global ignore file could leave vault files out of the history.
  Every git call of the vault now sets its own values. Existing vaults need nothing.
- **A git that is slow to start is no longer taken for a missing one.** On a busy machine `git --version` can need more than five
  seconds; the vault then reported that git could not be started, or with `AllowMissingGit` kept no history, until the application
  was restarted.

### Changed
- **Breaking: `IFileWatcherService` has a `FolderDeleted` event**, and `FileRenamedEventArgs` an `IsFolder`. `ErrorOccurred` is raised after the watcher
  was started again (before: one second earlier, while it was off). **Migration**: an own implementation of the interface adds the event.

### Dependencies
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.32.0 -> 0.33.0.
- Re-pinned sibling package(s) `FileFlux` 0.76.0 -> 0.77.0, `FluxIndex.Core` 0.118.0 -> 0.119.0, `FluxIndex.Storage.SQLite` 0.118.0 -> 0.119.0.

## [0.65.1] - 2026-12-28

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.74.0 -> 0.76.0, `FluxIndex.Core` 0.117.0 -> 0.118.0, `FluxIndex.Storage.SQLite` 0.117.0 -> 0.118.0. No source changes.

## [0.65.0] - 2026-12-24

### Added
- **An image enricher can say it looked and there is nothing to describe**: return `VaultImageDescription.NothingToDescribe`. The image is `VaultImage.NothingToDescribe`: neither pending nor failed, no warning is logged, and it is not offered again. A re-memorize keeps the mark; a changed image, or an entry removed and memorized anew, starts over.

### Changed
- **Breaking: `IVaultImageEnricher.DescribeAsync` returns `Task<VaultImageDescription?>`** (was `Task<string?>`). **Migration**: change the return type and make the method `async`; a returned string converts to a description, and `null` still means "not this time".
- **Breaking: `IVaultStorageService` gains `SetImageNothingToDescribeAsync`.** **Migration**: an implementation of your own records the mark on that image and clears its last failure.

## [0.64.0] - 2026-12-24

### Added
- **`FileVaultOptions.SelectImagesForEnrichment`** chooses which images the image enricher is called for. A rejected image is `VaultImage.NotSelected`: neither pending nor failed. `VaultImage` gains `Width`, `Height`, `Size` and `IsRenderedPage` to decide on.
- **`FileVaultOptions.PageRendering`** adds selected PDF pages to the entry's images as a picture of the whole page, so a chart drawn with lines and shapes can be described and found.
- **Chunks say when their text was read from a picture of the page**: `pages_read_from_image` names those pages (`"3-5"`).
- **Extraction hints name the pages, not only their number**: `page_reads_replaced_pages`, `page_reads_kept_pages` / `_failed_pages` / `_skipped_pages` by reason, `pages_with_lost_text`, and FileFlux's `pages_without_text`.

### Changed
- **Breaking: with an `IVaultImageEnricher` registered, the extractor no longer describes images too.** With FileFlux's `IImageToTextService` also registered, every image was described twice: in the text and as its own chunk. **Migration**: none to keep the description chunks; to have the descriptions in the text instead, do not register an `IVaultImageEnricher`. Stored entries change when they are extracted again.
- **Breaking: `IVaultStorageService` gains `SetImagesNotSelectedAsync`.** **Migration**: an implementation of your own records the given image ids as not selected and unmarks the others.
- **Breaking (FileFlux 0.74.0): hidden Office content is left out of the text, and a workbook's value merged over several rows is repeated on each of them.** Entries change when they are extracted again. FileFlux's changelog lists the options that restore the old output; the vault uses the defaults.

### Fixed
- **TIFF, JPEG 2000, EMF, WMF and JPEG XR images are stored with their own file extension** instead of `.bin`. A re-extraction keeps their descriptions.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.73.0 -> 0.74.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.115.0 -> 0.117.0.

## [0.63.0] - 2026-12-23

### Added
- **`SyncResult.HeldFolders`** names each watched folder whose entries a sync kept because the folder could not be read or held no file, with the reason and the number of entries.

### Fixed
- **Breaking: with `AutoCleanupOrphans`, a sync no longer removes every entry of a watched folder that is not there.** A share that was not connected, or the empty mount point of a volume that was not mounted, queued the removal of all its entries, which then had to be extracted and embedded again. Such entries no longer count in `OrphansDetected` either, with or without the option. **Migration**: after emptying a watched folder on purpose, call `CleanupOrphanedEntriesAsync` (or remove the folder from the watch list).

## [0.62.1] - 2026-12-23

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.72.1 -> 0.73.0, `FluxIndex.Core` 0.114.0 -> 0.115.0, `FluxIndex.Storage.SQLite` 0.114.0 -> 0.115.0. No source changes.

## [0.62.0] - 2026-12-22

### Added
- **A hybrid search says which legs answered.** `VaultSearchResult.Legs` (and `VaultPipelineSearchResponse.Legs`) reports each leg as completed, failed with its exception, or not available, and `IsDegraded` is `true` when one failed. `VaultSearchOptions.LegFailure = LegFailureMode.Throw` fails the search instead of answering from the other leg.
- **`VaultSearchOptions.RerankMaxContentLength`** sets how many characters of each chunk the reranker reads.

### Changed
- **Breaking: `IVaultPipeline.SearchAsync` takes `legFailure` before the cancellation token.** **Migration**: an implementation or test double adds the parameter; a caller that passes the token by position names it (`ct:`).
- **Breaking: a hybrid search throws when no leg could answer** (`HybridSearchLegException`, or the store's own exception on the native leg). Over a keyword index it returned an empty result. **Migration**: catch it where an outage was treated as no results.
- **Breaking: a reranker reads the whole chunk**; it read the first 512 characters, so scores and order change for longer chunks, and a server that rejects long input fails the search. **Migration**: set `RerankMaxContentLength` to 512 to keep the old behaviour, or to what your server accepts.
- **Breaking: a registered `IHybridSearchService` of your own returns `HybridSearchResponse`** (FluxIndex 0.114.0). **Migration**: return `new HybridSearchResponse { Results = … }`.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.72.0 -> 0.72.1, `FluxGuard.Remote` 0.28.0 -> 0.32.0, `FluxIndex.Core` 0.110.0 -> 0.114.0. FluxIndex 0.114.0 changes the hybrid search interface: a consumer that also uses FluxIndex directly moves both together.

## [0.61.1] - 2026-12-10

### Dependencies
- Re-pinned third-party packages: `Microsoft.Data.Sqlite` 11.0.0 -> 11.0.1, `Microsoft.Extensions.Hosting.Abstractions` 11.0.0 -> 11.0.1, `Microsoft.Extensions.Options` 11.0.0 -> 11.0.1.

## [0.61.0] - 2026-12-04

### Fixed
- **Breaking by observation: a keyword-index repair that returns leaves every entry it checked agreeing on both legs.** `RepairKeywordIndexAsync` reads the keyword leg back after rewriting an entry. An entry whose keyword leg still lacks rows is now a failure in `KeywordIndexRepairException.Failures`, not an entry counted as repaired. Its `Error` is the new `KeywordLegShortfallException`, whose `MissingChunkIds` lists the chunks. Before, such an entry was counted as repaired on every run and the next `AuditIndexAsync` reported it again. One known cause is a chunk with no keyword terms (a block of single letters or symbols): the relational keyword index of FluxIndex 0.109.0 does not store a row for it. **Migration**: catch `KeywordIndexRepairException` around a repair. For a `KeywordLegShortfallException` failure, retrying does not help; with a keyword index that keeps every row it is given, memorizing the entry again or removing the listed vector rows clears it.
- **A memorize job resumed from its checkpoint leaves the entry as an uninterrupted one would.** A job cut after a checkpoint (a host stopped or killed between two chunks) used to hand only the chunks it embedded after the resume to the legs written at the end of a job. The chunks committed before the cut got no keyword rows, so keyword search missed them until a repair or a re-index, and no graph entities; and when the job was replacing an earlier version of the document, the rows of that version were never removed and kept being returned. The resumed job now writes the keyword rows and builds the graph for every chunk and removes the rows it supersedes. Committed chunks are still not embedded again, except where the store does not hold them: a document edited between the cut and the resume used to lose the passages at the already counted positions. An entry left short by an earlier version is completed by `RepairKeywordIndexAsync`; one that still holds rows of a replaced version needs to be memorized again.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.109.0 -> 0.110.0, `FluxIndex.Storage.SQLite` 0.109.0 -> 0.110.0.

## [0.60.0] - 2026-12-02

### Dependencies
- **Breaking: the `Microsoft.Extensions.*` 11 line.** Re-pinned `Microsoft.Data.Sqlite` 10.0.14 -> 11.0.0, `Microsoft.Extensions.Hosting.Abstractions` 10.0.14 -> 11.0.0, `Microsoft.Extensions.Options` 10.0.14 -> 11.0.0. The packages keep their `net10.0` target; on a .NET 10 runtime an app now loads the 11.0 builds of `System.Text.Json`, `System.Diagnostics.DiagnosticSource` and the other packages these depend on, app-local over the runtime's own. Migration: a consumer that pins any of these at 10.x directly gets NU1605 on restore - move those pins to 11.0.0 in the same change.
- Re-pinned sibling package(s) `FileFlux` 0.71.0 -> 0.72.0, `FluxGuard.Remote` 0.27.0 -> 0.28.0, `FluxIndex.Core` 0.108.0 -> 0.109.0, `FluxIndex.Storage.SQLite` 0.108.0 -> 0.109.0.

## [0.59.2] - 2026-11-27

### Fixed
- **An inline memorize or refresh that fails keeps the exception it failed with.** `MemorizeAsync` / `RefreshAsync` with background processing off threw a bare `InvalidOperationException("Memorize failed for ...")` built from the message text, so a store's typed exception (for example a vector width mismatch or a lost extension) could only be recognised by parsing the message. It is now the `InnerException`, and `MemorizeResult.FailureException` (new, with `MemorizeResult.Failed` overloads that take the exception) carries it. A failure reported through the job queue persists text only and has no cause object.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.69.0 -> 0.70.0.
- Re-pinned sibling package(s) `FileFlux` 0.70.0 -> 0.71.0, `FluxIndex.Core` 0.107.0 -> 0.108.0, `FluxIndex.Storage.SQLite` 0.107.0 -> 0.108.0.

## [0.59.1] - 2026-11-16

### Fixed
- **Memorizing a file that another program holds open for writing works on Windows.** The content hash and the text read of a file without an extractor opened the source asking to deny writers, so a document its editor had open (the moment it is most often asked about) was refused with «being used by another process» before extraction began; both reads share the file for read, write and delete now. Nothing changes on macOS or Linux, which do not enforce share modes. A file read by the FileFlux extractor needs FileFlux 0.69.0 or later, which opens its sources the same way.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.105.0 -> 0.106.0, `FluxIndex.Storage.SQLite` 0.105.0 -> 0.106.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.106.0 -> 0.106.1, `FluxIndex.Storage.SQLite` 0.106.0 -> 0.106.1.
- Re-pinned sibling package(s) `FileFlux` 0.68.0 -> 0.69.0, `FluxIndex.Core` 0.106.1 -> 0.107.0, `FluxIndex.Storage.SQLite` 0.106.1 -> 0.107.0.

## [0.59.0] - 2026-11-09

### Added
- **A stored image knows the name the document text uses for it.** For a Word, PowerPoint or Excel picture the extracted Markdown refers to the media file (`![](image1.png)`) while the stored file and `Id` are the resource id (`rId9`), so a reference in the text never resolved to a stored file. `ImageArtifact.ReferenceName` and `VaultImage.ReferenceName` now carry the text's name, and the images manifest gains `referenceName` next to `fileName` (written only for an image that has one; an entry is filled by its next memorize). Needs FileFlux 0.68.0.

### Changed
- **README: the extraction hint `empty_extraction`** (a non-empty file that reads as nothing, FileFlux 0.68.0) is listed beside `no_text_layer` and `blank_page`; it passes through `ExtractionHints` as before.

### Dependencies
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.26.0 -> 0.27.0.
- Re-pinned sibling package(s) `FileFlux` 0.66.0 -> 0.67.0.
- Re-pinned sibling package(s) `FileFlux` 0.67.0 -> 0.68.0.

## [0.58.1] - 2026-10-28

### Dependencies
- FluxIndex 0.105.0 changes the token counts it reports and uses for non-English text (see its CHANGELOG); FluxFeed's own API is unchanged.
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.25.1 -> 0.26.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.103.1 -> 0.104.0, `FluxIndex.Storage.SQLite` 0.103.1 -> 0.104.0.
- Re-pinned sibling package(s) `FileFlux` 0.65.2 -> 0.65.3.
- Re-pinned sibling package(s) `FileFlux` 0.65.3 -> 0.66.0.
- Re-pinned third-party packages: 5 .NET servicing pins (Microsoft.Data, Microsoft.Extensions) 10.0.13 -> 10.0.14 (the 10.0.14 security servicing release).
- Re-pinned sibling package(s) `FluxIndex.Core` 0.104.0 -> 0.105.0, `FluxIndex.Storage.SQLite` 0.104.0 -> 0.105.0.

## [0.58.0] - 2026-10-23

### Changed
- **A vault search can pin the hybrid fusion method and leave the weights to FluxIndex.** `VaultSearchFusion.VectorWeight`
  is optional: `new VaultSearchFusion(FusionMethod.RRF)` runs rank fusion with the leg weights FluxIndex picks for each
  query, as `HybridSearchOptions` already allows. A set weight behaves as before. On a store-native hybrid leg an unset
  weight leaves the store's own weight.
- **Breaking**: `VaultSearchFusion.VectorWeight` and `KeywordWeight` are `double?`. Code that reads them as `double` adds
  `.Value` (or `?? fallback`); constructing a fusion with a weight is unchanged.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.65.1 -> 0.65.2.

## [0.57.0] - 2026-10-22

### Added
- **A vault search can choose how hybrid fuses its legs.** `VaultSearchOptions.Fusion` takes a `VaultSearchFusion(method,
  vectorWeight)` and passes the method and both leg weights (keyword = `1 - vectorWeight`) to the hybrid search, so a
  consumer can keep reciprocal rank fusion (`new VaultSearchFusion(FusionMethod.RRF, VectorWeight: 0.8)`) instead of
  FluxIndex's per-query default. Unset keeps today's behavior. On a store-native hybrid leg (rank fusion only) the weight
  is passed and any method other than `RRF` throws `NotSupportedException`.

### Changed
- **Breaking**: `IVaultPipeline.SearchAsync` has a new optional `fusion` parameter before `ct`. Callers that pass named
  arguments are unaffected; implementations of the interface add the parameter, and positional callers that pass a
  cancellation token as the sixth argument name it (`ct: token`).

### Dependencies
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.24.0 -> 0.25.0.
- Re-pinned sibling package(s) `FileFlux` 0.65.0 -> 0.65.1.
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.25.0 -> 0.25.1.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.102.0 -> 0.103.0, `FluxIndex.Storage.SQLite` 0.102.0 -> 0.103.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.103.0 -> 0.103.1, `FluxIndex.Storage.SQLite` 0.103.0 -> 0.103.1.

## [0.56.1] - 2026-10-17

### Fixed
- **Vectors FluxFeed writes now carry the vector-space revision they were computed in.** The pipeline (batch and per-chunk
  memorize) and `FluxIndexMemorizer` embed and call `IVectorStore.StoreBatchAsync` themselves, and stored every vector
  without a revision — so on FluxIndex 0.101.0 `CountVectorsOutsideSpaceAsync` counted all of them as outside the current
  space and an in-place re-embed could never be seen to finish. Each now records the revision the embedding service
  reports right after embedding (`IEmbeddingService.StampVectorSpace`, FluxIndex 0.102.0).

### Dependencies
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.22.1 -> 0.23.0.
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.23.0 -> 0.23.1.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.99.0 -> 0.100.0, `FluxIndex.Storage.SQLite` 0.99.0 -> 0.100.0.
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.23.1 -> 0.24.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.100.0 -> 0.101.0, `FluxIndex.Storage.SQLite` 0.100.0 -> 0.101.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.101.0 -> 0.102.0, `FluxIndex.Storage.SQLite` 0.101.0 -> 0.102.0.

## [0.56.0] - 2026-10-16

### Added
- **Entries embedded by another model are re-embedded.** `ChangeDetectionResult.EmbeddingOutdated` is true when an
  entry's `EmbeddedIdentity` differs from the identity the embedding service reports now, and the entry is recommended for
  Refresh (Memorize without refined content) — so `SyncAsync` queues it after the embedding model changed. Its refresh
  re-embeds every chunk instead of keeping stored rows whose text is unchanged. `VaultStatus` gains `CurrentEmbedding` and
  `OutdatedEmbeddingCount`; `IVaultPipeline` gains `CurrentEmbeddingIdentity` (default: null). Entries memorized before
  identities were recorded are not judged.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.94.0 -> 0.95.0, `FluxIndex.Storage.SQLite` 0.94.0 -> 0.95.0.
- Re-pinned sibling package(s) `FileFlux` 0.63.0 -> 0.63.1, `FluxIndex.Core` 0.95.0 -> 0.96.0, `FluxIndex.Storage.SQLite` 0.95.0 -> 0.96.0.
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.21.0 -> 0.22.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.96.0 -> 0.97.0, `FluxIndex.Storage.SQLite` 0.96.0 -> 0.97.0.
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.22.0 -> 0.22.1.
- Re-pinned sibling package(s) `FileFlux` 0.63.1 -> 0.64.0, `FluxIndex.Core` 0.97.0 -> 0.98.0, `FluxIndex.Storage.SQLite` 0.97.0 -> 0.98.0.
- Re-pinned sibling package(s) `FileFlux` 0.64.0 -> 0.65.0, `FluxIndex.Core` 0.98.0 -> 0.99.0, `FluxIndex.Storage.SQLite` 0.98.0 -> 0.99.0.

## [0.55.0] - 2026-10-15

### Added
- **`IVault.EntryStateChanged` reports every persisted change of an entry's state.** One `VaultEntryStateChange`
  (`FilepathHash`, `SourcePath`, `Previous` / `Current` `VaultEntryState` — stage, sync status, pending enrichment, chunk
  count, last error) per write that changes any of them, whichever component made it: memorize, refresh, upgrade, the
  background worker (a failed job's `Error` stage included), a scan that finds the source changed or deleted, a move
  (`PreviousFilepathHash`) and a removal (`Current` is `null`). A rewrite that changes none of them — a scan updating its
  check time — raises nothing. A host that showed live file status by polling can subscribe instead.
  **Breaking** for implementers of `IVault`: add `public event EventHandler<VaultEntryStateChange>? EntryStateChanged { add { } remove { } }`.
- **`IVaultQueueService.JobStateChanged` reports every job transition** — queued (added, retried, requeued, put back after a
  crash), processing, completed, failed (with `ErrorMessage`), cancelled — with the job as it now stands. With
  `EntryStateChanged` it covers a file's whole status, including a job that fails before it writes the entry.
  **Breaking** for implementers of `IVaultQueueService`: add `public event EventHandler<VaultJob>? JobStateChanged { add { } remove { } }`.

### Fixed
- **A `JobCompleted` handler that throws no longer turns the completed job into a failed one.** The event ran inside
  `CompleteAsync`, so the exception failed the call and the worker then recorded the job it had just completed as failed.
  Queue events are now raised after the queue's lock is released, one handler at a time, each failure logged — which also
  lets a handler call back into the queue (it used to deadlock).
- **A vault no longer stays alive for as long as its queue.** Every vault instance subscribed to the queue's completions and
  never let go; with a scoped vault (one per scope, one per watched-file change) they accumulated, each re-reading the entry
  on every completed upgrade.
- **An operator's `RequeueAsync` wakes the worker** (`JobEnqueued`) instead of waiting for its 30-second check.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.91.1 -> 0.92.0, `FluxIndex.Storage.SQLite` 0.91.1 -> 0.92.0.
- Re-pinned sibling package(s) `FileFlux` 0.62.0 -> 0.63.0, `FluxIndex.Core` 0.92.0 -> 0.93.0, `FluxIndex.Storage.SQLite` 0.92.0 -> 0.93.0.
- Microsoft.Extensions.* servicing 10.0.12 -> 10.0.13 (`Microsoft.Data.Sqlite`, `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Options`, `Microsoft.Extensions.Logging`, `Microsoft.Extensions.Hosting`) — the floor FluxIndex 0.94.0 carries.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.93.0 -> 0.94.0, `FluxIndex.Storage.SQLite` 0.93.0 -> 0.94.0.
- Test packages: xunit.v3 4.0.2, xunit.runner.visualstudio 4.0.1, Microsoft.Testing.Extensions.HangDump 2.5.1.

## [0.54.1] - 2026-10-14

### Fixed
- **A memorize whose git commit fails reports git's error and is retried, instead of recording a stale commit or
  failing for good.** `GitService.CommitAsync` did not check that `git commit` succeeded. When it failed (another git
  process holding the repository's index lock is the usual cause), a later commit returned the previous commit's hash as
  if the new content were recorded, and the vault's first commit threw `ArgumentOutOfRangeException` from slicing
  `rev-parse HEAD`'s output — which the job classifier ranks as a failure no retry can fix. It now throws an
  `IOException` carrying git's message, which the queue retries.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.85.0 -> 0.86.0, `FluxIndex.Storage.SQLite` 0.85.0 -> 0.86.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.86.0 -> 0.87.0, `FluxIndex.Storage.SQLite` 0.86.0 -> 0.87.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.87.0 -> 0.88.0, `FluxIndex.Storage.SQLite` 0.87.0 -> 0.88.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.88.0 -> 0.89.0, `FluxIndex.Storage.SQLite` 0.88.0 -> 0.89.0.
- Re-pinned sibling package(s) `FileFlux` 0.57.0 -> 0.58.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.89.0 -> 0.90.0, `FluxIndex.Storage.SQLite` 0.89.0 -> 0.90.0.
- Re-pinned sibling package(s) `FileFlux` 0.58.0 -> 0.59.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.90.0 -> 0.91.0, `FluxIndex.Storage.SQLite` 0.90.0 -> 0.91.0, `Iyu.Conventions.Testing` 0.6.0 -> 0.7.0.
- Re-pinned sibling package(s) `FileFlux` 0.59.0 -> 0.59.1.
- Re-pinned sibling package(s) `FileFlux` 0.59.1 -> 0.59.2.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.91.0 -> 0.91.1, `FluxIndex.Storage.SQLite` 0.91.0 -> 0.91.1.
- Re-pinned sibling package(s) `FileFlux` 0.59.2 -> 0.59.3, `Iyu.Conventions.Testing` 0.9.0 -> 0.10.0.
- Re-pinned sibling package(s) `FileFlux` 0.59.3 -> 0.60.0.
- Re-pinned sibling package(s) `FileFlux` 0.60.0 -> 0.61.0.
- Re-pinned sibling package(s) `FileFlux` 0.61.0 -> 0.62.0.

### Changed
- **The nuget.org «Release Notes» of every package link to the GitHub release of its version**, whose notes are this CHANGELOG's section for that version.

## [0.54.0] - 2026-10-10

### Added
- **«Documents like this one».** `IVault.FindSimilarEntriesAsync(filePath, VaultSimilarityOptions?)` returns the
  memorized entries closest to an entry, closest first, the entry itself excluded, as `VaultSimilarEntry(Entry, Score,
  ChunkIndex)`. The vault compares the entry's stored chunk vectors (their centroid, searched against the other
  entries' chunks; an entry scores by its best chunk). `VaultSimilarityOptions` takes a `PathScope` (read like
  `VaultSearchOptions.PathScope`), `TopK` and `MinScore`. Needs FluxIndex 0.85.0, whose sqlite-vec store returns the
  vectors it stored.

### Changed
- **Breaking: `IVault` and `IVaultPipeline` have a new member each** (`FindSimilarEntriesAsync`,
  `FindSimilarDocumentsAsync`). Migration: an implementation of either interface (a test fake, a custom pipeline
  registered with `AddFileVault<TPipeline>`) adds the member — a fake can throw `NotSupportedException`.
- **Information-level log lines in extraction and the vault pipeline build their arguments only when that level is
  enabled.** The re-extract, start-upgrade and purge-by-vault lines computed counts and joined lists on every call.
  The build now treats warnings as errors and runs the recommended analyzers, like the sibling packages.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.56.0 -> 0.57.0, `FluxIndex.Core` 0.83.0 -> 0.84.0, `FluxIndex.Storage.SQLite` 0.83.0 -> 0.84.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.84.0 -> 0.85.0, `FluxIndex.Storage.SQLite` 0.84.0 -> 0.85.0.

## [0.53.0] - 2026-10-10

### Added
- **A stored text chunk says which section it is in.** Its metadata carries `heading_path`
  (`VaultPipeline.HeadingPathMetadataKey`): the headings above the chunk, outermost first, joined with `" > "`
  (`"Install > Windows"`). A search hit can then be cited by section, not only by page. `ContentLocation` gains `HeadingPath`,
  and the FileFlux chunker fills it. `VaultPipeline.ChunkKindMetadataKey` names the `chunk_kind` key that table and image
  chunks already carry.

### Fixed
- **`VaultPipeline.PageNumberMetadataKey`'s documentation describes the key.** It had carried the summary of the RAG
  security step as well, so an IDE showed that text for the page-number key.

### Removed
- **Breaking** — **`TrackedFile` and its `TrackedFileStatus` enum are gone.** Nothing used them: no FluxFeed API returned,
  accepted or stored a `TrackedFile`. Migration: a tracked file is a `VaultEntry` — read its state from the `IVault` APIs.

### Dependencies
- Re-pinned sibling package(s) `FluxIndex.Core` 0.81.0 -> 0.82.0, `FluxIndex.Storage.SQLite` 0.81.0 -> 0.82.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.82.0 -> 0.83.0, `FluxIndex.Storage.SQLite` 0.82.0 -> 0.83.0.
- Re-pinned sibling package(s) `FileFlux` 0.55.0 -> 0.56.0.

## [0.52.0] - 2026-10-09

### Added
- **`FileVaultOptions.SlideRendering`** reaches FileFlux's extraction (`ExtractOptions.SlideRendering`, FileFlux 0.55.0):
  the presentation slides it selects are rendered and join the entry's images with their slide number, so a slide drawn
  as a diagram is described like any other image instead of reaching the index only as its labels. Null by default.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.54.0 -> 0.55.0.

## [0.51.1] - 2026-10-09

### Fixed
- **Runs on FluxIndex 0.81.0.** FluxIndex 0.81.0 moved `HybridSearchService` and its siblings from `FluxIndex.Core.Services` to
  `FluxIndex.Core.Application.Services`; FluxFeed 0.51.0 and earlier build the stock hybrid search service from the old name and fail to
  load it against FluxIndex 0.81.0. Move FluxFeed and FluxIndex together.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.51.0 -> 0.52.0, `FluxIndex.Core` 0.80.16 -> 0.80.17, `FluxIndex.Storage.SQLite` 0.80.16 -> 0.80.17.
- Re-pinned sibling package(s) `FileFlux` 0.52.0 -> 0.53.0.
- Re-pinned sibling package(s) `FileFlux` 0.53.0 -> 0.54.0, `FluxIndex.Core` 0.80.17 -> 0.81.0, `FluxIndex.Storage.SQLite` 0.80.17 -> 0.81.0.

## [0.50.5] - 2026-10-08

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.50.0 -> 0.50.1, `FluxIndex.Core` 0.80.15 -> 0.80.16, `FluxIndex.Storage.SQLite` 0.80.15 -> 0.80.16. No source changes.

## [0.50.4] - 2026-10-08

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.49.2 -> 0.50.0, `FluxIndex.Core` 0.80.14 -> 0.80.15, `FluxIndex.Storage.SQLite` 0.80.14 -> 0.80.15. No source changes.

## [0.50.3] - 2026-10-08

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.49.1 -> 0.49.2, `FluxIndex.Core` 0.80.13 -> 0.80.14, `FluxIndex.Storage.SQLite` 0.80.13 -> 0.80.14, `Iyu.Conventions.Testing` 0.4.0 -> 0.5.0. No source changes.

## [0.50.2] - 2026-10-07

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.49.0 -> 0.49.1, `FluxIndex.Core` 0.80.12 -> 0.80.13, `FluxIndex.Storage.SQLite` 0.80.12 -> 0.80.13. No source changes.

## [0.50.1] - 2026-10-07

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.48.1 -> 0.49.0, `FluxIndex.Core` 0.80.11 -> 0.80.12, `FluxIndex.Storage.SQLite` 0.80.11 -> 0.80.12. No source changes.

## [0.50.0] - 2026-10-07

### Added
- **Page reads and LLM refinement can wait for the upgrade too.** With `FileVaultOptions.DeferEnrichment`, extraction now
  runs without `PageReading` and without the refinement configured in `LlmRefine`, so a file is searchable on its native
  text without waiting for a vision model or an LLM. The entry records them as `EnrichmentStages.PageReads` /
  `LlmRefinement` in `PendingEnrichment`. `IVault.UpgradeAsync` extracts the document again with them, describes images
  and generates contexts as before, and re-embeds only the chunks whose text changed; the commit message says
  `re-extracted`. A scan with no text layer is kept for that upgrade instead of being indexed as empty. A refresh keeps
  the two stages pending (it re-chunks the stored extraction), and an upgrade whose source file is gone leaves them
  pending and runs the other stages.
- `ExtractionSettings.SkipLlmRefine`: the FileFlux extractor runs no LLM refinement at all — not the default
  whole-document rewrite — when it is set.
- **`IVault.EntryUpgraded`**: raised when an upgrade finishes, whether `UpgradeAsync` ran it directly or the background
  queue did, with the entry as it now stands (`PendingEnrichment` says what is still left). Not raised for a failed
  upgrade; a handler that throws is logged and changes nothing.

### Changed
- **Breaking**: `IVault` has a new member, `event EventHandler<VaultEntry>? EntryUpgraded`. Migration: a class that
  implements `IVault` (a test double, say) adds `public event EventHandler<VaultEntry>? EntryUpgraded { add { } remove { } }`.
- With `DeferEnrichment` on and `PageReading` or `LlmRefine` configured, `GetPendingEnrichmentAsync` now also lists
  entries whose only pending stages are page reads or refinement. A refinement left at its default (`LlmRefine` unset,
  the whole-document rewrite) still runs inline.

## [0.49.0] - 2026-10-07

### Added
- **A page-scoped refinement says why a page was not changed, and which pass failed.** Two extraction hints join the
  per-outcome counts: `llm_refine_native_reasons` (`page:no_pass_needed` when no pass applied and no model call was made,
  `page:passes_failed` when every call failed) and `llm_refine_pass_failures` (`page:pass:reason` — `truncated`,
  `context_too_small`, `empty_output`, `error`). One Information log line per document carries the counts and both lists,
  so «0 refined, 40 native» no longer hides a serving slot too small for the pages.

### Changed
- **Breaking**: `FileVaultOptions.LlmRefine` takes FileFlux 0.48.0's options, where `MinTokenCoverage` is now
  `MinNativeCoverage` and no longer counts a re-spacing (joining words a line wrap split) as lost text. Migration: rename
  the property; a threshold tuned against the old word count may now accept more pages.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.80.9 -> 0.80.10, `FluxIndex.Storage.SQLite` 0.80.9 -> 0.80.10.
- Re-pinned sibling package(s) `FileFlux` 0.48.0 -> 0.48.1.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.80.10 -> 0.80.11, `FluxIndex.Storage.SQLite` 0.80.10 -> 0.80.11.

### Dependencies
- FileFlux 0.48.0.

## [0.48.0] - 2026-10-07

### Added
- **`FileVaultOptions.PageReading` — scanned and damaged PDF pages read by a vision model at extraction.** The options
  reach FileFlux's page reading (FileFlux 0.47.0, `ExtractOptions.PageReading`): selected pages are rendered and read
  through FileFlux's registered `IImageToTextService`, and a read replaces a page's text only where the page could not be
  read. The outcome is in the extraction hints (`page_reads`, `page_reads_replaced`); a failed read is an extraction
  warning. Tenants made by `IVaultFactory` carry the setting. Off by default.
- **An image on a page read as a page is not described again.** FileFlux marks it (`ImageInfo.ReadAsPage`); the vault
  stores it with `ImageArtifact.ReadAsPage` / `VaultImage.ReadAsPage`, does not offer it to the image enricher and does
  not count it as pending enrichment — the page's text already carries it (a full-page scan would otherwise be indexed
  twice).

### Changed
- The FileFlux extractor extracts with the vault's extraction options before refining (it let refinement extract with
  none). `ExtractionSettings` gains `PageReading`.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.80.8 -> 0.80.9, `FluxIndex.Storage.SQLite` 0.80.8 -> 0.80.9.

### Dependencies
- FileFlux 0.47.0.

---

---

## [0.51.0] - 2026-10-08

### Added
- **An image shown on several pages names every page** — a picture a deck reuses on slides 1 and 4 used to reach the
  vault with its first slide only. `ImageArtifact.PageNumbers` / `VaultImage.PageNumbers` list every page (ascending;
  `PageNumber` stays the first), the image manifest records the list, and the description chunk carries
  `pageNumbers` (`"1,4"`, `VaultPipeline.PageNumbersMetadataKey`) beside the first-page keys. Single-page images and their
  manifests are unchanged. Needs FileFlux 0.51.0 (`ImageInfo.PageNumbers`); an entry gains the list on its next memorize.

### Dependencies
- Re-pinned sibling package(s) `FileFlux` 0.50.1 -> 0.51.0.

---

## [0.47.2] - 2026-10-07

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.46.0 -> 0.46.1, `FluxIndex.Core` 0.80.7 -> 0.80.8, `FluxIndex.Storage.SQLite` 0.80.7 -> 0.80.8. No source changes.

---

## [0.47.1] - 2026-10-07

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.45.0 -> 0.46.0, `FluxIndex.Core` 0.80.6 -> 0.80.7, `FluxIndex.Storage.SQLite` 0.80.6 -> 0.80.7. No source changes.

---

## [0.47.0] - 2026-10-06

### Added
- **Staged indexing.** `FileVaultOptions.DeferEnrichment` makes a file searchable on its native chunks first: memorize
  and refresh skip image descriptions and contextual enrichment and record what is left in
  `VaultEntry.PendingEnrichment`. `IVault.GetPendingEnrichmentAsync()` lists those entries, and
  `IVault.UpgradeAsync(path, priority, waitForCompletion)` (a queued `VaultJobType.Upgrade` job with background
  processing) runs the pending stages without re-extracting. Off by default.
- **An index pass embeds only what changed.** A chunk whose stored row is identical (text, position, metadata) is kept
  as it is instead of being embedded and written again — a refresh of unchanged content embeds nothing. Not with
  GraphRAG enabled (the graph is rebuilt from the written chunks).
- **Stored contexts are reused.** Contextual enrichment asks the port only for chunks without a stored context for the
  same passage of the same document text (`context_doc_hash` in chunk metadata).

### Fixed
- **A vault with background processing off chunks with its configured settings.** Direct memorize/refresh/upgrade calls
  used the `MemorizeOptions` defaults (1024 / 128 / `Auto`) instead of `FileVaultOptions.Chunking`, as the queue worker
  passes them; a refresh that re-extracted an outdated entry did the same.

### Changed
- **Breaking**: `IVault` gains `GetPendingEnrichmentAsync` and `UpgradeAsync`, `IVaultQueueService` gains
  `EnqueueUpgradeAsync`, and `IVaultPipeline` gains `UpgradeAsync`. Migration: an implementation or hand-written double
  of these interfaces adds the members (a test double can throw `NotImplementedException`).
- Re-pinned sibling package(s) `FileFlux` 0.44.0 -> 0.45.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.80.5 -> 0.80.6, `FluxIndex.Storage.SQLite` 0.80.5 -> 0.80.6.

---

## [0.46.1] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.43.0 -> 0.44.0, `FluxIndex.Core` 0.80.4 -> 0.80.5, `FluxIndex.Storage.SQLite` 0.80.4 -> 0.80.5. No source changes.

---

## [0.46.0] - 2026-10-06

### Added
- **`FileVaultOptions.LlmRefine` — page-scoped, checked LLM refinement for vault entries.** The options reach FileFlux's
  LLM refinement at extraction (it still runs only when an `ILlmRefiner` is registered). With
  `Scope = LlmRefineScope.Pages` each selected page is refined alone and kept only if it keeps the page's words and
  numbers. The entry keeps its page spans, so chunks keep their pages. The per-page outcome is in the extraction
  hints (`llm_refine_pages_refined` / `_native` / `_rejected` / `_skipped`, `llm_refine_rejected`). Tenants made by
  `IVaultFactory` carry the setting.

### Changed
- **Breaking**: `IExtractor.ExtractAsync(string sourcePath, ExtractionSettings? settings = null, CancellationToken ct = default)`
  replaces `ExtractAsync(string, CancellationToken)`; the vault passes its settings. Migration: an implementation adds
  the `settings` parameter (and may ignore it); a caller that passed the token positionally writes `ct: token`; an
  NSubstitute double configures `ExtractAsync(Arg.Any<string>(), Arg.Any<ExtractionSettings?>(), Arg.Any<CancellationToken>())`.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.80.3 -> 0.80.4, `FluxIndex.Storage.SQLite` 0.80.3 -> 0.80.4.

### Dependencies
- FileFlux 0.43.0.

---

## [0.45.2] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.41.1 -> 0.42.0, `FluxIndex.Core` 0.80.2 -> 0.80.3, `FluxIndex.Storage.SQLite` 0.80.2 -> 0.80.3. No source changes.

---

## [0.45.1] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.41.0 -> 0.41.1, `FluxIndex.Core` 0.80.1 -> 0.80.2, `FluxIndex.Storage.SQLite` 0.80.1 -> 0.80.2. No source changes.

---

## [0.45.0] - 2026-10-06

### Added
- **Tables are kept as structured rows.** Extraction stores the document's tables (from FileFlux `RawContent.Tables`)
  beside the text, and `IVault.GetTablesAsync(filePath)` returns them as `TableArtifact` — position-based `Id`
  (`t000`, …), `Rows`, `HeaderRows`, `Columns`, page or sheet, `Section`, `Caption`, `MergedCells`, `Confidence`,
  `DetectionMethod`. Rebuilt on re-extraction, removed with the entry. `ExtractionResult.Tables` carries them from any
  `IExtractor`. The extraction pipeline revision is raised, so entries extracted before read as outdated and pick the
  tables up on refresh.
- **Table chunks say what they are.** A chunk holding table rows is tagged `chunk_kind="table"` with
  `table_piece`/`table_pieces` and `table_row_start`/`table_row_end`, and — when the chunked text holds exactly the
  stored tables — `table_id`, `table_columns`, `table_section`, `table_caption`, `table_page`. `ContentChunk.Table`
  (`ContentTablePiece`) carries the piece from any `IChunker`.
- **Images the enricher cannot read are no longer offered to it.** `FileVaultOptions.ImageEnrichmentContentTypes`
  declares the content types the registered `IVaultImageEnricher` reads (a vision model: PNG, JPEG, WebP); an image of
  another type (TIFF, JPEG XR, EMF/WMF, SVG, BMP) is recorded at once as a permanent failure with the reason
  `unsupported_content_type:<type>`, so it is counted apart from enricher failures and costs no call. Null (default)
  offers every image, as before. Converting those images to a readable raster is not done yet.

### Changed
- **Breaking** — `IVault` gains `GetTablesAsync`, and `IVaultStorageService` gains `StoreTablesAsync`/`GetTablesAsync`.
  Migration: an `IVault` or `IVaultStorageService` implementation (a test double, for instance) adds them — returning
  an empty list is enough for a double.
- Re-pinned sibling package(s) `FileFlux` 0.40.0 -> 0.41.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.80.0 -> 0.80.1, `FluxIndex.Storage.SQLite` 0.80.0 -> 0.80.1.

---

## [0.44.5] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.79.1 -> 0.80.0, `FluxIndex.Storage.SQLite` 0.79.1 -> 0.80.0. No source changes.

---

## [0.44.4] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.79.0 -> 0.79.1, `FluxIndex.Storage.SQLite` 0.79.0 -> 0.79.1. No source changes.

---

## [0.44.3] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.78.0 -> 0.79.0, `FluxIndex.Storage.SQLite` 0.78.0 -> 0.79.0. No source changes.

---

## [0.44.2] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.39.1 -> 0.40.0, `FluxGuard.Remote` 0.20.0 -> 0.21.0, `FluxIndex.Core` 0.77.1 -> 0.78.0, `FluxIndex.Storage.SQLite` 0.77.1 -> 0.78.0. No source changes.

---

## [0.44.1] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.39.0 -> 0.39.1, `FluxIndex.Core` 0.77.0 -> 0.77.1, `FluxIndex.Storage.SQLite` 0.77.0 -> 0.77.1. No source changes.

---

## [0.44.0] - 2026-10-06

### Fixed
- **Stopping the host while a document is being memorized no longer marks that document as failed.** The memorize and
  refresh pipelines caught the cancellation like any error: the entry went to `Error`, the queue recorded a failed
  attempt (counted toward the retry limit and classified by exception type), and an interrupted indexing run was
  reported as an indexing failure. A cancelled run still rolls back what it half-wrote, then lets the cancellation
  through; the job stays in progress and is resumed on the next start. Creating an entry's git repository no longer
  treats a cancellation as a non-fatal git error.

### Changed
- **`IVault.SearchAsync` throws when the search cannot run.** Before, every failure of the index, the embedding service or
  the pipeline was caught and returned as a result with `IsSuccess = false` and an `ErrorMessage`, which a caller that
  only read `Items` saw as "nothing matched". Now the exception the pipeline raised reaches the caller. An empty result
  means only that nothing matched.
  **Breaking**: `VaultSearchResult.IsSuccess`, `VaultSearchResult.ErrorMessage` and `VaultSearchResult.Error(...)` are
  removed. Replace `if (!result.IsSuccess)` with a `try`/`catch` around the call.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.76.1 -> 0.77.0, `FluxIndex.Storage.SQLite` 0.76.1 -> 0.77.0.

---

## [0.43.10] - 2026-10-06

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.38.3 -> 0.39.0, `FluxIndex.Core` 0.76.0 -> 0.76.1, `FluxIndex.Storage.SQLite` 0.76.0 -> 0.76.1. No source changes.

---

## [0.43.9] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.75.1 -> 0.76.0, `FluxIndex.Storage.SQLite` 0.75.1 -> 0.76.0. No source changes.

---

## [0.43.8] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.75.0 -> 0.75.1, `FluxIndex.Storage.SQLite` 0.75.0 -> 0.75.1. No source changes.

---

## [0.43.7] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.74.2 -> 0.75.0, `FluxIndex.Storage.SQLite` 0.74.2 -> 0.75.0. No source changes.

---

## [0.43.6] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.38.2 -> 0.38.3, `FluxGuard.Remote` 0.19.1 -> 0.20.0, `FluxIndex.Core` 0.74.1 -> 0.74.2, `FluxIndex.Storage.SQLite` 0.74.1 -> 0.74.2. No source changes.

---

## [0.43.5] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.38.1 -> 0.38.2, `FluxIndex.Core` 0.74.0 -> 0.74.1, `FluxIndex.Storage.SQLite` 0.74.0 -> 0.74.1. No source changes.

---

## [0.43.4] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.73.8 -> 0.74.0, `FluxIndex.Storage.SQLite` 0.73.8 -> 0.74.0. No source changes.

---

## [0.43.3] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.37.2 -> 0.38.1, `FluxIndex.Core` 0.73.6 -> 0.73.8, `FluxIndex.Storage.SQLite` 0.73.6 -> 0.73.8. No source changes.

---

## [0.43.2] - 2026-10-05

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.37.1 -> 0.37.2, `FluxGuard.Remote` 0.19.0 -> 0.19.1, `FluxIndex.Core` 0.73.5 -> 0.73.6, `FluxIndex.Storage.SQLite` 0.73.5 -> 0.73.6. No source changes.

---

## [0.43.1] - 2026-10-04

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.37.0 -> 0.37.1, `FluxIndex.Core` 0.73.4 -> 0.73.5, `FluxIndex.Storage.SQLite` 0.73.4 -> 0.73.5. No source changes.

---

## [0.43.0] - 2026-10-04

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.36.2 -> 0.37.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.73.3 -> 0.73.4, `FluxIndex.Storage.SQLite` 0.73.3 -> 0.73.4.

### Added
- **An extractor upgrade can reach documents whose source never changes: `FileVaultOptions.Reextraction`.** Every
  extraction now records which extractor made it (`VaultEntry.ExtractedBy` — e.g. `FileFlux 0.36.2`, plus FluxFeed's
  pipeline revision). With `Reextraction = WhenExtractorMinorChanges` (or `WhenExtractorChanges`, patch releases
  included), a refresh of an entry an older extractor made re-extracts it, and change detection/sync recommends
  Memorize for it — except over uncommitted vault edits, which are refreshed as before. Entries extracted before this
  release have no record and count as outdated. Default `Never`: nothing re-extracts unless you opt in.
- **`VaultStatus.CurrentExtraction` / `OutdatedExtractionCount`**: how many entries an opt-in would re-extract, read
  before deciding. `ChangeDetectionResult.ExtractionOutdated` per file. `ExtractionIdentity.IsOutdatedBy` for your own
  comparison. To re-extract one file regardless of policy, call `MemorizeAsync` (it always re-extracts).
- **Breaking (custom extractors only):** `IExtractor` gains `ExtractionIdentity? Identity { get; }`. Return `null` if
  your extractor cannot say; its entries are then never judged outdated.

### Fixed
- **A re-extraction that finds fewer images no longer keeps the previous extraction's.** The image manifest was
  rewritten only when the new extraction had images, and image files the new extraction did not produce stayed on
  disk. The manifest now always describes the latest extraction, and files it does not name are removed.

---

## [0.42.8] - 2026-10-04

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.36.1 -> 0.36.2. No source changes.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.73.2 -> 0.73.3, `FluxIndex.Storage.SQLite` 0.73.2 -> 0.73.3.

---

## [0.42.7] - 2026-10-04

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.36.0 -> 0.36.1. No source changes.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.73.1 -> 0.73.2, `FluxIndex.Storage.SQLite` 0.73.1 -> 0.73.2.

---

## [0.42.6] - 2026-10-03

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.35.0 -> 0.36.0, `FluxIndex.Core` 0.73.0 -> 0.73.1, `FluxIndex.Storage.SQLite` 0.73.0 -> 0.73.1. No source changes.

---

## [0.42.5] - 2026-10-03

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.34.3 -> 0.35.0, `FluxIndex.Core` 0.72.1 -> 0.73.0, `FluxIndex.Storage.SQLite` 0.72.1 -> 0.73.0. No source changes.

---

## [0.42.4] - 2026-10-03

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.34.2 -> 0.34.3, `FluxIndex.Core` 0.71.3 -> 0.72.1, `FluxIndex.Storage.SQLite` 0.71.3 -> 0.72.1. No source changes.

---

## [0.42.3] - 2026-10-03

### Changed
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.18.2 -> 0.19.0, `FluxIndex.Core` 0.71.2 -> 0.71.3, `FluxIndex.Storage.SQLite` 0.71.2 -> 0.71.3. No source changes.

---

## [0.42.2] - 2026-10-02

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.34.1 -> 0.34.2, `FluxIndex.Core` 0.71.1 -> 0.71.2, `FluxIndex.Storage.SQLite` 0.71.1 -> 0.71.2. No source changes.

---

## [0.42.1] - 2026-10-02

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.34.0 -> 0.34.1, `FluxGuard.Remote` 0.18.1 -> 0.18.2, `FluxIndex.Core` 0.70.0 -> 0.71.1, `FluxIndex.Storage.SQLite` 0.70.0 -> 0.71.1. No source changes.

---

## [0.42.0] - 2026-10-02

### Fixed
- **Image-description chunks carry the page the image is on.** A text chunk from a PDF says where it sits with
  `pageNumber` / `ff_start_page` / `ff_end_page`; an image-description chunk had none of them, so every image read as
  "page unknown" in a citation or a page-scoped evaluation. It now carries the same three keys (start = end) when the
  page is known. An entry memorized before this release gains them on its next memorize — the image's description is
  carried forward, so the enricher is not called again; a refresh does not re-extract and leaves them absent.

### Added
- `ImageArtifact.PageNumber` and `VaultImage.PageNumber` (recorded in the image manifest).

### Dependencies
- FileFlux 0.33.12 → 0.34.0 (`ImageInfo.PageNumber`).

---

## [0.41.3] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.69.1 -> 0.70.0, `FluxIndex.Storage.SQLite` 0.69.1 -> 0.70.0. No source changes.

---

## [0.41.2] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.11 -> 0.33.12, `FluxIndex.Core` 0.69.0 -> 0.69.1, `FluxIndex.Storage.SQLite` 0.69.0 -> 0.69.1. No source changes.

---

## [0.41.1] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.68.0 -> 0.69.0, `FluxIndex.Storage.SQLite` 0.68.0 -> 0.69.0. No source changes.

---

## [0.41.0] - 2026-10-01

### Changed
- **A keyword-index repair no longer stops at the first entry that fails.** `RepairKeywordIndexAsync` (every overload)
  rewrites every other entry, then throws `KeywordIndexRepairException` with the counts of the run (`Result`) and the
  entries that were not rewritten (`Failures`: source path, document id, error). Before, a timeout on one entry of a large
  vault ended the run there, leaving the rest written the old way and no record of where it stopped. A failed entry keeps
  its previous keyword rows. Cancellation still stops the run at once.

### Added
- **`IVault.RepairKeywordIndexAsync(filePaths, scope)`** rewrites the keyword rows of the named entries only — for
  retrying `KeywordIndexRepairException.Failures`. An untracked path is refused (`KeyNotFoundException`) before anything
  is written. Default interface implementation throws `NotSupportedException`; `VaultManager` implements it.

### Changed (search)
- **Vault search embeds its query in the query role** (`IEmbeddingService.GenerateQueryEmbeddingAsync`, FluxIndex 0.68.0),
  so an asymmetric embedding model registered for the vault applies its query convention. A symmetric model behaves as
  before. A test double that stubs only `GenerateEmbeddingAsync` must stub `GenerateQueryEmbeddingAsync` for searches.
- **Every package now carries the `LICENSE` text**, not only the MIT expression.

### Dependencies
- `FluxIndex.Core` / `FluxIndex.Storage.SQLite` 0.67.2 -> 0.68.0.

---

## [0.40.1] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.67.1 -> 0.67.2, `FluxIndex.Storage.SQLite` 0.67.1 -> 0.67.2. No source changes.

---

## [0.40.0] - 2026-10-01

### Added
- **A folder watched with `autoMemorize: true` now keeps the vault in step by itself.** Created and saved files are
  memorized (debounced — one save, one memorize), deleted files removed, renamed files moved with `MoveAsync` and
  renamed folders with `MoveFolderAsync` (nothing extracted or embedded again); a rename to a name the folder's patterns
  reject removes the entry. Changes apply in order on a background loop; a failure is logged and the next change still
  applies. Before, `autoMemorize` was recorded and never read, and nothing subscribed to the watcher's events.
  If you subscribed to `IFileWatcherService` yourself for a folder you add with `autoMemorize: true`, drop those handlers
  (the work would run twice); folders added without it behave as before.

### Fixed
- **Watched folders belong to the vault, not to the scope they were added from.** Every scope of the container's
  `IVault` now sees, pauses, resumes and removes the same folders (before, a later scope saw none, and a folder's watcher
  could no longer be stopped through the vault). Each `IVaultFactory` tenant keeps its own folders.

## [0.39.5] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.67.0 -> 0.67.1, `FluxIndex.Storage.SQLite` 0.67.0 -> 0.67.1. No source changes.

---

## [0.39.4] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.66.1 -> 0.67.0, `FluxIndex.Storage.SQLite` 0.66.1 -> 0.67.0. No source changes.

---

## [0.39.3] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.10 -> 0.33.11, `FluxIndex.Core` 0.66.0 -> 0.66.1, `FluxIndex.Storage.SQLite` 0.66.0 -> 0.66.1. No source changes.

---

## [0.39.2] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.9 -> 0.33.10.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.65.1 -> 0.66.0, `FluxIndex.Storage.SQLite` 0.65.1 -> 0.66.0.

### Fixed
- **A vault can be built in a container whose embedding service is FluxIndex's keyword-only placeholder**
  (`NoEmbeddingService`, what a FluxIndex context without an embedder registers since FluxIndex 0.65.0). Building one
  threw, because the pipeline bound the vector store to an identity the placeholder refuses to name. The vault now
  behaves as it does with no embedding service: files are processed, vectors are not indexed, a search returns nothing.
- `FluxIndexMemorizer` resolved in such a container says it needs an embedding service instead of failing on the
  identity.

---

## [0.39.1] - 2026-10-01

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.8 -> 0.33.9, `FluxIndex.Core` 0.64.0 -> 0.65.1, `FluxIndex.Storage.SQLite` 0.64.0 -> 0.65.1. No source changes.

---

## [0.39.0] - 2026-09-30

### Added
- **A tracked file can be moved or renamed without being embedded again.** `IVault.MoveAsync(sourcePath,
  destinationPath)` moves the entry directory (git history included), the entry record and every index leg — vector
  store, keyword index, GraphRAG graph — to the new path. Chunks get the ids a memorize at the new path would write and
  new `source_path`, `file_name`, `filepath_hash` and `document_id` metadata; their vectors are kept. Everything is
  checked before anything is written, and a later failure moves the earlier legs and the directory back. Returns a
  `VaultMoveResult`.
- **`IVault.MoveFolderAsync(sourceFolder, destinationFolder)`** moves every entry under a folder; an entry that cannot
  move is reported in `VaultFolderMoveResult.Errors` and stays tracked under its old path while the others move.
- `IVaultPipeline.ReassignAsync`, `IVaultStorageService.MoveEntryStorageAsync` and `VaultEntry.Relocate` are the steps
  the move is made of. The two `IVault` members have a default implementation that throws `NotSupportedException`, so
  other `IVault` implementations keep compiling.

### Changed
- **The documentation no longer says a watched folder is indexed automatically.** It never was: `IFileWatcherService`
  raises created, modified, deleted and renamed events, and nothing in FluxFeed subscribes to them — the `autoMemorize`
  argument of `AddWatchedFolderAsync` is only recorded on `WatchedFolder.AutoMemorize`. The README quick start now
  registers the folder and runs `SyncAsync`, and a new *Watching folders* section shows how to route the events to
  `MemorizeAsync`, `RemoveAsync` and `MoveAsync`. The XML docs of `AddWatchedFolderAsync`, `IFileWatcherService` and
  `WatchedFolder.AutoMemorize` say the same.
- **Documentation comments describe behaviour only.** Comments and test descriptions no longer cite tracker ids,
  decision records or the applications a defect was found in; past CHANGELOG entries keep the change and drop the tool
  that made it.
- Re-pinned sibling package(s) `FileFlux` 0.33.7 -> 0.33.8, `FluxGuard.Remote` 0.18.0 -> 0.18.1.

### Fixed
- **`RemoveWatchedFolderAsync(folderId, removeTrackedFiles: true)` no longer removes entries from sibling folders.** It
  matched a bare string prefix, so removing `docs` also removed the entries under `docs2/`. Entries now have to lie
  inside the folder (up to a directory separator; a trailing separator on the watched path makes no difference) — the
  check `MoveFolderAsync`, folder scans and directory search scopes already made, now shared by all four.

### Dependencies
- Requires FluxIndex.Core 0.64.0 (`ReassignDocumentAsync` on the vector store and keyword index, `ReassignChunksAsync`
  on the GraphRAG service).

---

## [0.38.0] - 2026-09-30

### Changed
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.17.1 -> 0.18.0.
- Re-pinned sibling package(s) `FileFlux` 0.33.6 -> 0.33.7.

### Fixed
- **A search no longer writes to the vector store or reads the vault document by document.** Earlier releases copied
  each chunk's document id into its metadata on the first scoped search of each document, so old chunks could match
  the scope filter. FluxIndex 0.63.0 resolves the `document_id` scope to the chunk's own document id in every vector
  store and keyword index, so the migration is gone. The copy it made never reached the keyword index, which is why a
  hybrid or keyword search could still miss chunks indexed before the copy existed; those chunks are now in scope with
  no re-index.

### Removed
- **Breaking: `VaultScopeTagBackfillState` and the `scopeTagBackfillState` parameter of the `VaultPipeline`
  constructor.** Migration: drop the argument; `AddFileVault` no longer registers the type.

### Dependencies
- `FluxIndex.Core` and `FluxIndex.Storage.SQLite` 0.62.1 -> 0.63.0 (required: the scope resolution above).

---

## [0.37.14] - 2026-09-30

### Changed
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.17.0 -> 0.17.1.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.62.0 -> 0.62.1, `FluxIndex.Storage.SQLite` 0.62.0 -> 0.62.1.

### Fixed
- **Every C# example in the README compiles against the current API, and a test keeps it that way.** Seven examples did
  not compile as written: six used types (`VaultEntry`, `VaultJobPriority`, `VaultJobStatus`, `FileVaultOptions`,
  `VaultPipeline`, the `LogWarning` extension) from namespaces they did not import, and the image-enricher example read an
  undeclared field and declared its class before a statement. A test now compiles each block.
- **The README no longer says a store bound to a different embedder fails at startup.** FluxFeed binds the store when the
  vault pipeline is first built, not at host start; the sqlite-vec store gives a different embedder its own vector table
  rather than throwing, and `EmbeddingModelMismatchException` is thrown only when one store instance is bound to two
  different embedders.
- **The hybrid-search documentation describes every keyword leg and both fusion modes.** A registered
  `IHybridSearchService` without `IKeywordSearchService` also reports `KeywordIndex`, over an index FluxFeed does not
  write; the stock hybrid service fuses queries containing `API`, `HTTP`, `JSON`, `SQL`, `AI` or `ML` by weighted sum, so
  their scores are not rank-sized. The `VaultSearchOptions.SearchStrategy` XML doc now names the `IKeywordSearchService`
  path it omitted.

---

## [0.37.13] - 2026-09-30

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.5 -> 0.33.6. No source changes.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.61.6 -> 0.62.0, `FluxIndex.Storage.SQLite` 0.61.6 -> 0.62.0.

---

## [0.37.12] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.61.5 -> 0.61.6, `FluxIndex.Storage.SQLite` 0.61.5 -> 0.61.6. No source changes.

---

## [0.37.11] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.4 -> 0.33.5, `FluxIndex.Core` 0.61.4 -> 0.61.5, `FluxIndex.Storage.SQLite` 0.61.4 -> 0.61.5. No source changes.

---

## [0.37.10] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.3 -> 0.33.4. No source changes.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.61.3 -> 0.61.4, `FluxIndex.Storage.SQLite` 0.61.3 -> 0.61.4.

---

## [0.37.9] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.2 -> 0.33.3, `FluxIndex.Core` 0.61.2 -> 0.61.3, `FluxIndex.Storage.SQLite` 0.61.2 -> 0.61.3. No source changes.

---

## [0.37.8] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.61.1 -> 0.61.2, `FluxIndex.Storage.SQLite` 0.61.1 -> 0.61.2. No source changes.

---

## [0.37.7] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.1 -> 0.33.2, `FluxIndex.Core` 0.61.0 -> 0.61.1, `FluxIndex.Storage.SQLite` 0.61.0 -> 0.61.1. No source changes.

---

## [0.37.6] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.33.0 -> 0.33.1, `FluxIndex.Core` 0.60.1 -> 0.61.0, `FluxIndex.Storage.SQLite` 0.60.1 -> 0.61.0. No source changes.

---

## [0.37.5] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.32.0 -> 0.33.0, `FluxIndex.Core` 0.60.0 -> 0.60.1, `FluxIndex.Storage.SQLite` 0.60.0 -> 0.60.1. No source changes.

---

## [0.37.4] - 2026-09-29

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.59.5 -> 0.60.0, `FluxIndex.Storage.SQLite` 0.59.5 -> 0.60.0.

### Fixed
- **The "GraphRAG is enabled but IGraphRAGService is not registered" error names only `AddFullGraphRAG()`.** It also suggested
  `AddGraphRAGService()`, which registered the service without what it needs and is removed in FluxIndex 0.60.0.

---

## [0.37.3] - 2026-09-29

### Fixed
- **The `VaultBasePath` documentation states the real default:** one vault at `<working directory>/.vault` (`VaultDirectoryName`),
  not a `.vault` next to each source file. The `AdditionalTextExtensions` doc now says where the extensions apply (the plain-text
  fallback and the indexable set).
- **README:** the vector-store package the examples use (`FluxIndex.Storage.SQLite`), options binding from configuration, the RAG
  security DI registration, the queue operations on `IVaultQueueService`, what `AddFileVaultWithFluxIndex` adds, and the other
  registration entry points and options.

## [0.37.2] - 2026-09-28

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.13 -> 0.32.0, `FluxIndex.Core` 0.59.4 -> 0.59.5, `FluxIndex.Storage.SQLite` 0.59.4 -> 0.59.5. No source changes.

---

## [0.37.1] - 2026-09-28

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.12 -> 0.31.13, `FluxIndex.Core` 0.59.3 -> 0.59.4, `FluxIndex.Storage.SQLite` 0.59.3 -> 0.59.4. No source changes.

---

## [0.37.0] - 2026-09-28

### Fixed
- **`FileVaultOptions.MaxRetryCount` sets how often a failed job is retried.** Every job was created with three retries whatever the option said; jobs now take the value of the options the queue service is built with.
- **`FileVaultOptions.EnableRealTimeWatch = false` stops file watching.** Every added or resumed folder was watched regardless. With it off, a watched folder is still registered for scans and sync, but no file-system watcher runs for it.

### Removed
- **Breaking: `FileVaultOptions.QueuePollingIntervalMs`.** The queue worker waits on a job signal rather than polling, so the setting had nothing to control. Delete the assignment.
- **Breaking: `FileVaultOptions.VersionRetentionCount`.** The vault keeps no per-file version history, so there was nothing to retain. Delete the assignment.

---

## [0.36.3] - 2026-09-28

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.11 -> 0.31.12, `FluxIndex.Core` 0.59.2 -> 0.59.3, `FluxIndex.Storage.SQLite` 0.59.2 -> 0.59.3. No source changes.

---

## [0.36.2] - 2026-09-28

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.10 -> 0.31.11, `FluxIndex.Core` 0.59.1 -> 0.59.2, `FluxIndex.Storage.SQLite` 0.59.1 -> 0.59.2. No source changes.

---

## [0.36.1] - 2026-09-28

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.8 -> 0.31.10, `FluxIndex.Core` 0.59.0 -> 0.59.1, `FluxIndex.Storage.SQLite` 0.59.0 -> 0.59.1. No source changes.

---

## [0.36.0] - 2026-09-27

### Fixed
- **Removing or re-indexing a document now also cleans the GraphRAG graph store.** The vault deleted a document's chunks
  from the vector and keyword legs only. The graph store kept the communities, entity-to-chunk links and relationships
  derived from them, so a removed document stayed in community listings and entity lookups, and an edit that replaced
  every chunk left the old communities behind. `RemoveAsync` and the re-index swap now call FluxIndex's
  `IGraphRAGService.ForgetChunksAsync` with the chunks they delete, in the vault's graph partition. It does nothing when
  no GraphRAG service or graph store is registered.

### Dependencies
- FluxIndex.Core / FluxIndex.Storage.SQLite 0.58.0 -> 0.59.0 (`ForgetChunksAsync`).

---

## [0.35.11] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.57.1 -> 0.58.0, `FluxIndex.Storage.SQLite` 0.57.1 -> 0.58.0. No source changes.

---

## [0.35.10] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.7 -> 0.31.8, `FluxIndex.Core` 0.57.0 -> 0.57.1, `FluxIndex.Storage.SQLite` 0.57.0 -> 0.57.1. No source changes.

---

## [0.35.9] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.56.0 -> 0.57.0, `FluxIndex.Storage.SQLite` 0.56.0 -> 0.57.0. No source changes.

---

## [0.35.8] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.55.4 -> 0.56.0, `FluxIndex.Storage.SQLite` 0.55.4 -> 0.56.0. No source changes.

---

## [0.35.7] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.6 -> 0.31.7, `FluxIndex.Core` 0.55.3 -> 0.55.4, `FluxIndex.Storage.SQLite` 0.55.3 -> 0.55.4. No source changes.

---

## [0.35.6] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.5 -> 0.31.6, `FluxIndex.Core` 0.55.2 -> 0.55.3, `FluxIndex.Storage.SQLite` 0.55.2 -> 0.55.3. No source changes.

---

## [0.35.5] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.4 -> 0.31.5, `FluxIndex.Core` 0.55.1 -> 0.55.2, `FluxIndex.Storage.SQLite` 0.55.1 -> 0.55.2. No source changes.

---

## [0.35.4] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.3 -> 0.31.4, `FluxIndex.Core` 0.55.0 -> 0.55.1, `FluxIndex.Storage.SQLite` 0.55.0 -> 0.55.1. No source changes.

---

## [0.35.3] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.54.1 -> 0.55.0, `FluxIndex.Storage.SQLite` 0.54.1 -> 0.55.0. No source changes.

---

## [0.35.2] - 2026-09-27

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.1 -> 0.31.3, `FluxIndex.Core` 0.53.1 -> 0.54.1, `FluxIndex.Storage.SQLite` 0.53.1 -> 0.54.1. No source changes.

---

## [0.35.1] - 2026-09-26

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.31.0 -> 0.31.1, `FluxIndex.Core` 0.53.0 -> 0.53.1, `FluxIndex.Storage.SQLite` 0.53.0 -> 0.53.1. No source changes.

---

## [0.35.0] - 2026-09-26

### Added
- **A vault search hit can say which page or stretch of a recording it came from.** Chunks now carry `pageNumber`, `ff_start_page`/`ff_end_page` (paginated sources) and `ff_start_seconds`/`ff_end_seconds` (recordings) metadata — the keys are `VaultPipeline.*MetadataKey` constants and match FluxIndex's own FileFlux integration. Extraction records where each stretch of the stored text came from (`ExtractionResult.Spans`, kept beside `extracted.md` as `extracted.spans.json`), and memorize hands those spans to the chunker. If `refined.md` was edited by hand, the stored offsets no longer fit it: its chunks are indexed without a location and a warning is logged, until the document is re-extracted.

### Changed
- **Breaking**: `IChunker.ChunkAsync(string content, IReadOnlyList<ContentSpan>? spans, ChunkingOptions options, CancellationToken ct)` returns `IReadOnlyList<ContentChunk>` (text plus `Location`). A custom chunker takes the extra `spans` argument (it may ignore it) and wraps each string in `new ContentChunk(text)`.
- `IVaultStorageService` gains `StoreContentSpansAsync` / `GetContentSpansAsync`; a custom storage implementation adds them.
- The FileFlux extractor stores the refined text (rule-based, then LLM when a refiner is registered) instead of the text of one whole-document chunk, and the FileFlux chunker hands FileFlux the stored text directly (`IDocumentProcessorFactory.Create(RawContent)`, FileFlux 0.31.0) instead of writing it to a temporary `.txt` file. The chunker no longer runs LLM refinement a second time on text that was already refined at extraction.
- Re-pinned sibling package(s) `FileFlux` 0.30.0 -> 0.31.0.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.52.3 -> 0.53.0, `FluxIndex.Storage.SQLite` 0.52.3 -> 0.53.0.

---

## [0.34.5]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.29.2 -> 0.30.0, `FluxIndex.Core` 0.52.1 -> 0.52.2, `FluxIndex.Storage.SQLite` 0.52.1 -> 0.52.2. No source changes.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.52.2 -> 0.52.3, `FluxIndex.Storage.SQLite` 0.52.2 -> 0.52.3.

---

## [0.34.4]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.29.1 -> 0.29.2. No source changes.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.52.0 -> 0.52.1, `FluxIndex.Storage.SQLite` 0.52.0 -> 0.52.1.

---

## [0.34.3]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.29.0 -> 0.29.1, `FluxIndex.Core` 0.51.4 -> 0.52.0, `FluxIndex.Storage.SQLite` 0.51.4 -> 0.52.0. No source changes.

---

## [0.34.2]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.28.2 -> 0.29.0, `FluxIndex.Core` 0.51.3 -> 0.51.4, `FluxIndex.Storage.SQLite` 0.51.3 -> 0.51.4. No source changes.

---

## [0.34.1]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.28.1 -> 0.28.2, `FluxIndex.Core` 0.51.2 -> 0.51.3, `FluxIndex.Storage.SQLite` 0.51.2 -> 0.51.3. No source changes.

---

## [0.34.0]

### Added
- **Vault search can rerank.** `VaultSearchOptions.UseReranker = true` hands a candidate pool to the registered
  FluxIndex `IReranker` and returns `TopK` of its order; `RerankCandidateCount` sets the pool (default `TopK * 3`,
  never below `TopK`). Same names and meaning as FluxIndex `SearchOptions`, so a vault search and an SDK search over
  one index rerank the same way. `VaultSearchResultItem.Score` is then the reranker's score and the new
  `RetrievalScore` keeps the retrieval score; `MinScore` still filters on the retrieval score, before reranking.
  Setting `UseReranker` with no reranker registered throws `InvalidOperationException`. Off by default.
- Tenant vaults from `IVaultFactory` resolve the reranker from their scope, like the pipeline's optional services.

---

## [0.33.19]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.28.0 -> 0.28.1, `FluxIndex.Core` 0.51.1 -> 0.51.2, `FluxIndex.Storage.SQLite` 0.51.1 -> 0.51.2. No source changes.

---

## [0.33.18]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.51.0 -> 0.51.1, `FluxIndex.Storage.SQLite` 0.51.0 -> 0.51.1. No source changes.

---

## [0.33.17]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.27.1 -> 0.28.0, `FluxIndex.Core` 0.50.6 -> 0.51.0, `FluxIndex.Storage.SQLite` 0.50.6 -> 0.51.0. No source changes.

---

## [0.33.16]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.27.0 -> 0.27.1, `FluxIndex.Core` 0.50.5 -> 0.50.6, `FluxIndex.Storage.SQLite` 0.50.5 -> 0.50.6. No source changes.

---

## [0.33.15]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.26.1 -> 0.27.0, `FluxIndex.Core` 0.50.4 -> 0.50.5, `FluxIndex.Storage.SQLite` 0.50.4 -> 0.50.5. No source changes.

---

## [0.33.14]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.26.0 -> 0.26.1, `FluxIndex.Core` 0.50.2 -> 0.50.4, `FluxIndex.Storage.SQLite` 0.50.2 -> 0.50.4. No source changes.

---

## [0.33.13]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.25.1 -> 0.26.0, `FluxIndex.Core` 0.50.1 -> 0.50.2, `FluxIndex.Storage.SQLite` 0.50.1 -> 0.50.2. No source changes.

---

## [0.33.12]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.25.0 -> 0.25.1, `FluxIndex.Core` 0.49.0 -> 0.50.1, `FluxIndex.Storage.SQLite` 0.49.0 -> 0.50.1. No source changes.

---

## [0.33.11]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.24.1 -> 0.25.0, `FluxIndex.Core` 0.48.1 -> 0.49.0, `FluxIndex.Storage.SQLite` 0.48.1 -> 0.49.0. No source changes.

---

## [0.33.10]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.20 -> 0.24.1, `FluxIndex.Core` 0.48.0 -> 0.48.1, `FluxIndex.Storage.SQLite` 0.48.0 -> 0.48.1. No source changes.

---

## [0.33.9]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.47.0 -> 0.48.0, `FluxIndex.Storage.SQLite` 0.47.0 -> 0.48.0. No source changes.

---

## [0.33.8]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.19 -> 0.23.20, `FluxIndex.Core` 0.46.4 -> 0.47.0, `FluxIndex.Storage.SQLite` 0.46.4 -> 0.47.0. No source changes.

---

## [0.33.7]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.18 -> 0.23.19, `FluxIndex.Core` 0.46.3 -> 0.46.4, `FluxIndex.Storage.SQLite` 0.46.3 -> 0.46.4. No source changes.

---

## [0.33.6]

### Changed
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.16.0 -> 0.17.0, `FluxIndex.Core` 0.46.2 -> 0.46.3, `FluxIndex.Storage.SQLite` 0.46.2 -> 0.46.3. No source changes.

---

## [0.33.5]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.46.1 -> 0.46.2, `FluxIndex.Storage.SQLite` 0.46.1 -> 0.46.2. No source changes.

---

## [0.33.4]

### Changed
- Re-pinned sibling package(s) `FluxGuard.Remote` 0.15.1 -> 0.16.0, `FluxIndex.Core` 0.46.0 -> 0.46.1, `FluxIndex.Storage.SQLite` 0.46.0 -> 0.46.1. No source changes.

---

## [0.33.3]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.45.0 -> 0.46.0, `FluxIndex.Storage.SQLite` 0.45.0 -> 0.46.0. No source changes.

---

## [0.33.2]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.44.7 -> 0.45.0, `FluxIndex.Storage.SQLite` 0.44.7 -> 0.45.0. No source changes.
- README: how to register the keyword index on the SQLite stack (`AddSQLiteKeywordSearch`, FluxIndex 0.45.0).
  FluxIndex 0.45.0 also makes every hybrid leg fetch at least as many candidates as the fused list returns, for any
  caller of `HybridSearchService`.

---

## [0.33.1]

### Fixed
- **A `MinScore` on a `Hybrid` search no longer empties the result (regression in 0.32.0).** With a keyword service
  registered, 0.32.0 compared `VaultSearchOptions.MinScore` with the fused score, which is rank-sized (about 0.016
  at best), so any similarity-sized threshold — `0.3`, say — dropped every hit. It is again a similarity floor on
  the vector leg, applied before fusion, as it was through 0.31.4 and still is on the native leg. The same holds
  when you register your own `IHybridSearchService`: the threshold now arrives as `VectorOptions.MinScore`, not as
  `MinFusedScore`, so such a consumer may see *more* results than before for the same threshold.
- **A search no longer re-reads every document of the vault.** The one-time check for chunks that predate the
  `document_id` scope tag remembered what it had examined on the pipeline, which is registered scoped — so a host
  that opens a scope per request paid one `GetByDocumentIdAsync` per vault entry on every search (6 206 reads per
  search on a 6 206-entry vault). What it has examined is now a singleton (`VaultScopeTagBackfillState`, registered
  by `AddFileVault`): each document is read once per process. A pipeline you construct yourself keeps a private one
  unless you pass the new optional constructor argument.
- **A `Hybrid` search returns up to `TopK` results.** Since 0.32.0 each leg fetched its default of 10 candidates
  whatever `TopK` asked for, so a request for 25 returned about 15. Each leg now fetches `TopK * 2`.

### Changed
- Correction to the 0.32.0 note below: the keyword-index leg does not fuse by relative score at 0.7 / 0.3. It
  fuses by weighted reciprocal rank with weights chosen from the query's length — see "Hybrid" in the README.
  Hybrid scores were rank-sized before 0.32.0 as well; only the weights changed.
- Re-pinned sibling package(s) `FluxIndex.Core` 0.44.6 -> 0.44.7, `FluxIndex.Storage.SQLite` 0.44.6 -> 0.44.7. No source changes.

---

## [0.33.0]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.44.5 -> 0.44.6, `FluxIndex.Storage.SQLite` 0.44.5 -> 0.44.6. No source changes.

### Fixed
- **`FileVaultOptions.MaxFileSizeMB` is enforced.** It was declared (default 100 MB, documented as "larger files will be
  skipped") and read by nothing, so files of any size were extracted and indexed. A folder scan now skips a file over
  the limit (counted in `ScanResult.SkippedFilesCount`), and memorizing one fails permanently with the size in the
  message — the queue does not retry it. `0` or less means no limit.

### Removed
- **Breaking: `WatchOptions`.** No API accepted it; folder watching is configured through `FileVaultOptions` and the
  watch call's own parameters.

### Added
- An options-reachability roster test (`Iyu.Conventions.Testing`) keeps every public option read by the library.

---

## [0.32.0]

### Changed
- **Hybrid search fuses over your keyword index when you register one, so a text analyzer and keyword fields apply to
  hybrid too.** With `IKeywordSearchService` registered, a `Hybrid` request now fuses the vector leg with that same
  index — the one the `Keyword` strategy searches and ingestion writes — through the registered `IHybridSearchService`,
  or the stock `HybridSearchService` when none is registered. Before, a vector store with native hybrid (sqlite-vec +
  FTS5) always won, so hybrid ran over a second keyword table with its own tokenizer: a registered `ITextAnalyzer`
  (for example `CjkBigramTextAnalyzer`) and `KeywordFieldOptions` reached the keyword strategy only. Native hybrid is
  still used when no keyword service is registered. The document scope reaches both legs before fusion either way.
  **Scores change** for consumers with both registered: fusion is `HybridSearchService`'s rather than the store's.
  (This note first said "relative score, vector 0.7 / keyword 0.3"; that was wrong — see 0.33.1.)

### Added
- **`IVaultPipeline.HybridKeywordLeg` reports which keyword index hybrid uses** (`KeywordIndex`, `Native` or `None`),
  and the pipeline logs it once at Information. **Breaking** for code that implements `IVaultPipeline` itself.

---

## [0.31.4]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.17 -> 0.23.18, `FluxIndex.Core` 0.44.4 -> 0.44.5, `FluxIndex.Storage.SQLite` 0.44.4 -> 0.44.5. No source changes.

---

## [0.31.3]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.16 -> 0.23.17, `FluxIndex.Core` 0.44.2 -> 0.44.4, `FluxIndex.Storage.SQLite` 0.44.2 -> 0.44.4. No source changes.

---

## [0.31.2]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.15 -> 0.23.16, `FluxIndex.Core` 0.44.0 -> 0.44.2, `FluxIndex.Storage.SQLite` 0.44.0 -> 0.44.2. No source changes.

---

## [0.31.1]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.14 -> 0.23.15, `FluxGuard.Remote` 0.15.0 -> 0.15.1. No source changes.

---

## [0.31.0]

### Changed
- A tenant-scoped vault (`FileVaultOptions.VaultId` set) builds its GraphRAG index in the graph partition named by its `VaultId` (FluxIndex 0.44.0 partitions), so vaults sharing one graph store no longer merge each other's entities or see each other's communities. The caller's `MemorizeOptions.GraphRAGOptions` are copied, not changed; options that name a different partition are refused. A vault without a `VaultId` is unchanged.
- FluxIndex dependency raised to 0.44.0.

---

## [0.30.3]

### Changed
- Microsoft.Extensions.* / Microsoft.Data.Sqlite / EF Core pins raised to 10.0.12 (September 2026 .NET servicing).
- Re-pinned sibling package(s) `FileFlux` 0.23.12 -> 0.23.14, `FluxIndex.Core` 0.43.0 -> 0.43.1, `FluxIndex.Storage.SQLite` 0.43.0 -> 0.43.1. No source changes.

---

## [0.30.2]

### Fixed
- The package now ships its XML documentation file. Every public member of `IVault`, `IVaultPipeline` and the
  option types has carried `///` docs for a long time, but `GenerateDocumentationFile` was never set, so the
  nupkg held only the dll and a consumer's IDE showed nothing — the 0.30.0 `RepairKeywordIndexAsync(KeywordIndexRepairScope, …)`
  overload and `KeywordIndexRepairScope` itself read as undocumented from the outside. Generating the file also
  surfaced what a never-compiled doc set hides: three `cref`s that did not resolve or were ambiguous
  (`SyncAsync`, `RefreshAsync`, `RepairKeywordIndexAsync` — the ambiguity a consumer hit in its own docs) and
  missing `<param>` tags on the `IVaultQueueService` enqueue and `GetJobsAsync` members; all fixed. No code changes.

---

## [0.30.1]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.11 -> 0.23.12, `FluxGuard.Remote` 0.14.2 -> 0.15.0, `FluxIndex.Core` 0.42.0 -> 0.43.0, `FluxIndex.Storage.SQLite` 0.42.0 -> 0.43.0. No source changes.

---

## [0.30.0]

### Added
- **`KeywordIndexRepairScope`** — `IVault.RepairKeywordIndexAsync(scope)` and
  `IVaultPipeline.RepairKeywordIndexAsync(entries, scope)`. `Mismatched` is the existing behaviour;
  `All` rewrites every entry from the vector leg whether or not its legs agree. That is the shape a
  text-analyzer or keyword-field change leaves behind: every keyword row present under the right id,
  every one written the old way, so the id comparison found nothing to do and the only way to
  re-index the keyword leg was a full re-memorize (re-extract, re-chunk, re-embed). The rows are
  rebuilt from the chunks the vector store returns, metadata included, so the fields the current
  configuration reads (`file_name`, `title`, ...) are populated; nothing is re-embedded.

### Fixed
- **A missing file is now recorded as a `Permanent` failure.** The worker's own `FileNotFoundException`
  path reported through the unclassified `FailAsync` overload, so the job was persisted as "not
  classified" — retried by budget and never refused on an operator's rerun request — although
  `MemorizeFailureClassifier` already ranks a missing file `Permanent`.

### Changed
- `IVaultQueueService.FailAsync(jobId, errorMessage)` documents what "not classified" means: the queue
  treats it as retryable, and only a recorded `Permanent` stops retries and refuses a rerun. A consumer
  that replaces the default worker and reports deterministic failures through this overload gets them
  retried and rerun with nothing to say why; prefer the classifying overload.

---

## [0.29.5]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.10 -> 0.23.11, `FluxGuard.Remote` 0.14.1 -> 0.14.2, `FluxIndex.Core` 0.41.1 -> 0.42.0, `FluxIndex.Storage.SQLite` 0.41.1 -> 0.42.0. No source changes.

---

## [0.29.4]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.9 -> 0.23.10. No source changes.

---

## [0.29.3]

### Changed
- Re-pinned sibling package(s) `FileFlux` 0.23.8 -> 0.23.9, `FluxIndex.Core` 0.41.0 -> 0.41.1, `FluxIndex.Storage.SQLite` 0.41.0 -> 0.41.1. No source changes.
- Raised `Microsoft.Extensions.*` package references to 10.0.12 (latest servicing release). The re-pinned sibling releases declare `Microsoft.Extensions.*` floors above the previous references.

---

## [0.29.2]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.40.1 -> 0.41.0, `FluxIndex.Storage.SQLite` 0.40.1 -> 0.41.0. No source changes.

---

## [0.29.1]

### Changed
- Re-pinned sibling package(s) `FluxIndex.Core` 0.40.0 -> 0.40.1, `FluxIndex.Storage.SQLite` 0.40.0 -> 0.40.1. No source changes.

---

## [0.29.0]

### Breaking
- `IVault.StatusAsync()` no longer runs change detection, queries the index legs or walks the entry directories.
  It used to call `DetectChangesAsync` for every entry — a source hash, a `git status` process and a `meta.json`
  write each, roughly 30 ms per entry — so a status read was a change sweep that wrote to disk. It now costs what
  listing the entries costs and writes nothing.
- Removed from `VaultStatus`: `ChangedSourceCount`, `ChangedVaultCount`, `ChangedEntries` (use
  `DetectChangesAsync()`), `VectorRowCount`, `KeywordRowCount`, `IndexMismatchedEntryCount` (use
  `AuditIndexAsync()`), `TotalStorageSizeBytes` (use `GetStorageSizeAsync()`).
- `StatusAsync()` no longer refreshes the persisted `SyncStatus` that `GetEntriesNeedingSyncAsync()` and
  `ListByStatusAsync()` read. Call `DetectChangesAsync()` where fresh sync state is needed.
- `TotalEntries`, the stage counts and `OrphanedCount` exclude entries being removed (`RemovalPending`,
  `RemovalPartial`); `RemovalPendingCount` and `RemovalPartialCount` still report them.
- New `IVault` members (a hand-written implementation must add them): `DetectChangesAsync(CancellationToken)`,
  `AuditIndexAsync(CancellationToken)`, `GetStorageSizeAsync(CancellationToken)`.

### Added
- `IVault.DetectChangesAsync(CancellationToken)` runs change detection for every entry not being removed, persists
  each entry's `SyncStatus`, and returns a `VaultChangeReport` (`SourceChanged`, `VaultChanged`, `SourceDeleted`).
- `IVault.AuditIndexAsync(CancellationToken)` returns a `VaultIndexAudit` (`IndexedChunkCount`, `VectorRowCount`,
  `KeywordRowCount`, `MismatchedEntryCount`) for the searchable entries.
- `IVault.GetStorageSizeAsync(CancellationToken)` returns the bytes on disk under the entry directories.

---

## [0.28.1]

### Changed
- Contextual enrichment: when the `IContextualEnrichmentService` port succeeds but returns a blank context for a
  chunk, that chunk is still indexed as it was, but it is now tagged `enrichment=empty` and a warning names how many
  chunks of which document got no context. Before, such a chunk carried no `enrichment` tag at all and looked exactly
  like enrichment being off. A blank context is not a failure under either `ContinueOnError` setting.
  `VaultPipeline.EnrichmentMetadataKey` now has three values: `contextual`, `empty`, `failed`.

---

## [0.28.0]

### Breaking
- `IVault.RepairKeywordIndexAsync` and `IVaultPipeline.RepairKeywordIndexAsync` are new interface members. A
  hand-written `IVault` or `IVaultPipeline` implementation (for example a test fake) must add them; substitutes
  generated by a mocking library are unaffected.
- Requires FluxIndex 0.40.0 (`FluxIndex.Core`, `FluxIndex.Storage.SQLite`), which removes unreferenced SDK settings,
  service implementations and options — see its changelog.

### Added
- `IVault.RepairKeywordIndexAsync` rebuilds a drifted keyword leg from the vector leg: for every searchable entry
  whose two legs disagree, it writes the vector rows to the keyword index and removes the keyword rows the vector
  store does not hold. Nothing is re-embedded, and entries whose legs agree are left alone. It throws when no keyword
  index or vector store is registered.

### Changed
- A generation swap and a rollback remove superseded keyword rows with a single
  `IKeywordSearchService.DeleteChunksAsync` call instead of one call per chunk.
- Pinned FileFlux 0.23.8: the FileVault entry points no longer leave `SizeLimit` set on the host's shared
  `IMemoryCache`.

### Fixed
- `RecoverStuckJobsAsync` no longer resets a job this process is still running. Called while a pipeline held a job
  (a periodic recovery pass, or a second queue instance over the same `queue.db`), it used to hand that job out again,
  and two pipelines raced the same entry. Recovery now skips the jobs this process has dequeued and not yet reported,
  so it is safe to call at any time. One `queue.db` is consumed by one process.
- Entry artifacts (extracted and refined markdown, append text, QA, image bytes, image manifest) are written
  atomically. Overlapping writers could previously leave the tail of a longer version behind a shorter one, after
  which the image manifest no longer parsed and every later memorize of the entry failed.
- Image manifest updates are serialized per entry, so overlapping description updates no longer drop each other.
- A memorize that finds an unreadable image manifest logs a warning and rebuilds it instead of failing, so an
  already-damaged entry recovers.
