//! Deterministic row-group packing.
//!
//! Files are visited in path order and row groups in file order. Row groups accumulate into the
//! current task until adding the next one would exceed `target_task_bytes` of projected
//! compressed bytes; a file can therefore span several tasks. A row group whose projected
//! uncompressed bytes exceed `max_buffered_bytes` cannot fit a leaf's memory floor, so it is
//! isolated in its own task placed on a native worker.

use crate::Placement;
use crate::footer::RowGroupInfo;

/// The row groups of one file assigned to one task, in file order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileSlice {
    /// Index into the planner's sorted file list.
    pub file: usize,
    pub row_groups: Vec<RowGroupInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskDraft {
    pub slices: Vec<FileSlice>,
    pub placement: Placement,
    pub projected_compressed_bytes: u64,
    pub projected_uncompressed_bytes: u64,
    pub max_row_group_uncompressed_bytes: u64,
    pub worker_reads: usize,
}

impl TaskDraft {
    fn empty() -> Self {
        Self {
            slices: Vec::new(),
            placement: Placement::Leaf,
            projected_compressed_bytes: 0,
            projected_uncompressed_bytes: 0,
            max_row_group_uncompressed_bytes: 0,
            worker_reads: 0,
        }
    }

    fn push(&mut self, file: usize, rg: RowGroupInfo, file_reads: usize) {
        if self.slices.last().is_none_or(|slice| slice.file != file) {
            self.worker_reads = self.worker_reads.saturating_add(file_reads);
        }
        self.worker_reads = self.worker_reads.saturating_add(rg.worker_reads);
        self.projected_compressed_bytes += rg.projected_compressed_bytes;
        self.projected_uncompressed_bytes += rg.projected_uncompressed_bytes;
        self.max_row_group_uncompressed_bytes = self
            .max_row_group_uncompressed_bytes
            .max(rg.projected_uncompressed_bytes);
        match self.slices.last_mut() {
            Some(slice) if slice.file == file => slice.row_groups.push(rg),
            _ => self.slices.push(FileSlice {
                file,
                row_groups: vec![rg],
            }),
        }
    }
}

/// Packs `files` (each a list of row groups in file order) into tasks.
///
/// Row groups with zero rows carry no data and are dropped; a file left without row groups
/// produces no task.
pub(crate) fn pack(
    files: &[Vec<RowGroupInfo>],
    target_task_bytes: u64,
    max_buffered_bytes: u64,
    max_row_groups: usize,
    reads: Option<(usize, &[usize])>,
) -> Vec<TaskDraft> {
    let mut tasks = Vec::new();
    let mut current = TaskDraft::empty();
    let mut groups = 0;
    for (file, row_groups) in files.iter().enumerate() {
        let file_reads = reads.map_or(0, |(_, overhead)| overhead[file]);
        for rg in row_groups.iter().copied().filter(|rg| rg.num_rows > 0) {
            if rg.projected_uncompressed_bytes > max_buffered_bytes {
                if !current.slices.is_empty() {
                    tasks.push(std::mem::replace(&mut current, TaskDraft::empty()));
                    groups = 0;
                }
                let mut native = TaskDraft::empty();
                native.placement = Placement::Native;
                native.push(file, rg, file_reads);
                tasks.push(native);
                continue;
            }
            let would_be = current
                .projected_compressed_bytes
                .saturating_add(rg.projected_compressed_bytes);
            let additional = if current.slices.last().is_none_or(|slice| slice.file != file) {
                file_reads
            } else {
                0
            };
            let would_read = current
                .worker_reads
                .saturating_add(additional)
                .saturating_add(rg.worker_reads);
            let exceeds_reads = reads.is_some_and(|(max, _)| would_read > max);
            if groups == max_row_groups
                || (groups > 0 && (would_be > target_task_bytes || exceeds_reads))
            {
                tasks.push(std::mem::replace(&mut current, TaskDraft::empty()));
                groups = 0;
            }
            current.push(file, rg, file_reads);
            groups += 1;
        }
    }
    if !current.slices.is_empty() {
        tasks.push(current);
    }
    tasks
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rgs(sizes: &[(u64, u64, u64)]) -> Vec<RowGroupInfo> {
        let mut first = 0;
        sizes
            .iter()
            .enumerate()
            .map(|(i, &(rows, compressed, uncompressed))| {
                let rg = RowGroupInfo {
                    index: i as u32,
                    first_row_index: first,
                    num_rows: rows,
                    projected_compressed_bytes: compressed,
                    projected_uncompressed_bytes: uncompressed,
                    worker_reads: 1,
                };
                first += rows;
                rg
            })
            .collect()
    }

    fn shape(tasks: &[TaskDraft]) -> Vec<Vec<(usize, Vec<u32>)>> {
        tasks
            .iter()
            .map(|t| {
                t.slices
                    .iter()
                    .map(|s| (s.file, s.row_groups.iter().map(|r| r.index).collect()))
                    .collect()
            })
            .collect()
    }

    #[test]
    fn read_budget_charges_footers_and_deletion_vectors_again_after_splitting() {
        let mut files = vec![rgs(&[(1, 10, 10); 32]), rgs(&[(1, 10, 10)])];
        for group in &mut files[0] {
            group.worker_reads = 8;
        }
        let tasks = pack(&files, 1_000, 16_000, 32, Some((256, &[4, 2])));
        assert_eq!(tasks.len(), 2);
        assert_eq!(tasks[0].slices[0].row_groups.len(), 31);
        assert_eq!(tasks[0].worker_reads, 252);
        assert_eq!(tasks[1].worker_reads, 15);
    }

    #[test]
    fn splits_a_file_across_tasks_at_row_group_boundaries() {
        let files = vec![rgs(&[(10, 40, 80), (10, 40, 80), (10, 40, 80)])];
        let tasks = pack(&files, 100, 1_000, usize::MAX, None);
        assert_eq!(
            shape(&tasks),
            vec![vec![(0, vec![0, 1])], vec![(0, vec![2])]]
        );
        assert_eq!(tasks[1].slices[0].row_groups[0].first_row_index, 20);
        assert!(tasks.iter().all(|t| t.placement == Placement::Leaf));
    }

    #[test]
    fn packs_small_files_together() {
        let files = vec![
            rgs(&[(1, 10, 10)]),
            rgs(&[(1, 10, 10)]),
            rgs(&[(1, 90, 90)]),
        ];
        let tasks = pack(&files, 25, 1_000, usize::MAX, None);
        assert_eq!(
            shape(&tasks),
            vec![vec![(0, vec![0]), (1, vec![0])], vec![(2, vec![0])]]
        );
        assert_eq!(tasks[0].projected_compressed_bytes, 20);
    }

    #[test]
    fn oversize_row_group_is_isolated_on_native() {
        let files = vec![rgs(&[(5, 10, 10), (5, 10, 5_000), (5, 10, 10)])];
        let tasks = pack(&files, 1_000, 100, usize::MAX, None);
        assert_eq!(
            shape(&tasks),
            vec![vec![(0, vec![0])], vec![(0, vec![1])], vec![(0, vec![2])]]
        );
        let placements: Vec<_> = tasks.iter().map(|t| t.placement).collect();
        assert_eq!(
            placements,
            vec![Placement::Leaf, Placement::Native, Placement::Leaf]
        );
        assert_eq!(tasks[1].max_row_group_uncompressed_bytes, 5_000);
    }

    #[test]
    fn empty_row_groups_and_files_are_dropped() {
        let files = vec![rgs(&[(0, 0, 0)]), rgs(&[(0, 0, 0), (3, 1, 1)]), Vec::new()];
        let tasks = pack(&files, 100, 100, usize::MAX, None);
        assert_eq!(shape(&tasks), vec![vec![(1, vec![1])]]);
    }

    #[test]
    fn a_row_group_larger_than_the_target_still_gets_a_task() {
        let files = vec![rgs(&[(1, 500, 10), (1, 500, 10)])];
        let tasks = pack(&files, 100, 1_000, usize::MAX, None);
        assert_eq!(shape(&tasks), vec![vec![(0, vec![0])], vec![(0, vec![1])]]);
    }

    #[test]
    fn bounds_zero_column_tasks_across_files() {
        let files = vec![
            rgs(&[(5, 0, 0), (7, 0, 0)]),
            rgs(&[(11, 0, 0)]),
            rgs(&[(13, 0, 0)]),
        ];
        let tasks = pack(&files, 100, 1_000, 2, None);
        assert_eq!(
            shape(&tasks),
            vec![vec![(0, vec![0, 1])], vec![(1, vec![0]), (2, vec![0])]]
        );
        let rows: u64 = tasks
            .iter()
            .flat_map(|t| &t.slices)
            .flat_map(|f| &f.row_groups)
            .map(|rg| rg.num_rows)
            .sum();
        assert_eq!(rows, 36);
    }
}
