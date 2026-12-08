//! Range assignment, Algorithm 1 step 3 (D13, etcd-keys.md §6).

/// Returns the partitions of one topic that consumer `me` owns under range
/// assignment, in ascending order.
///
/// Partitions are sorted numerically and members by consumer id (byte order), so
/// every member computes the same answer from the same etcd revision. With
/// `N = |P| / |C|` and `M = |P| mod |C|`, the member at index `i` takes a
/// consecutive range of `N` partitions, plus one more if `i < M`.
/// Input order and duplicates do not matter. Returns an empty list if `me` is not
/// in `members`, or if there are no partitions.
pub fn assign_range<S: AsRef<str>>(partitions: &[i32], members: &[S], me: &str) -> Vec<i32> {
    let mut parts = partitions.to_vec();
    parts.sort_unstable();
    parts.dedup();

    let mut ids: Vec<&str> = members.iter().map(AsRef::as_ref).collect();
    ids.sort_unstable();
    ids.dedup();

    let Some(i) = ids.iter().position(|id| *id == me) else {
        return Vec::new();
    };
    let (n, m) = (parts.len() / ids.len(), parts.len() % ids.len());
    let start = i * n + i.min(m);
    let len = n + usize::from(i < m);
    parts[start..start + len].to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The assignment of every member, in member order.
    fn all(partitions: &[i32], members: &[&str]) -> Vec<Vec<i32>> {
        members
            .iter()
            .map(|me| assign_range(partitions, members, me))
            .collect()
    }

    #[test]
    fn uneven_split_gives_the_first_members_one_extra() {
        let parts: Vec<i32> = (0..7).collect();
        assert_eq!(
            all(&parts, &["a", "b", "c"]),
            vec![vec![0, 1, 2], vec![3, 4], vec![5, 6]]
        );
    }

    #[test]
    fn more_members_than_partitions_leaves_the_last_members_empty() {
        assert_eq!(
            all(&[0, 1], &["a", "b", "c"]),
            vec![vec![0], vec![1], vec![]]
        );
    }

    #[test]
    fn one_member_takes_every_partition() {
        assert_eq!(assign_range(&[2, 0, 1], &["only"], "only"), vec![0, 1, 2]);
    }

    #[test]
    fn unsorted_input_gives_the_same_result_as_sorted() {
        let sorted = all(&[0, 1, 2, 3, 4], &["a", "b"]);
        let a = assign_range(&[4, 1, 3, 0, 2], &["b", "a"], "a");
        let b = assign_range(&[4, 1, 3, 0, 2], &["b", "a"], "b");
        assert_eq!(vec![a, b], sorted);
    }

    #[test]
    fn partitions_sort_numerically_not_as_text() {
        // As text, "10" sorts right after "1", which would give "a" partition 10.
        let parts = [10, 2, 9, 1, 8, 0, 7, 3, 6, 4, 5];
        assert_eq!(
            all(&parts, &["a", "b"]),
            vec![vec![0, 1, 2, 3, 4, 5], vec![6, 7, 8, 9, 10]]
        );
    }

    #[test]
    fn members_sort_by_consumer_id_bytes() {
        // Uppercase sorts before lowercase in byte order.
        assert_eq!(all(&[0, 1], &["b", "B"]), vec![vec![1], vec![0]]);
    }

    #[test]
    fn non_member_and_no_partitions_get_nothing() {
        assert!(assign_range(&[0, 1], &["a"], "z").is_empty());
        assert!(assign_range(&[], &["a"], "a").is_empty());
        assert!(assign_range::<&str>(&[0], &[], "a").is_empty());
    }

    #[test]
    fn duplicates_are_ignored() {
        let (parts, members) = ([1, 0, 1, 0], ["a", "b", "a"]);
        assert_eq!(assign_range(&parts, &members, "a"), vec![0]);
        assert_eq!(assign_range(&parts, &members, "b"), vec![1]);
    }

    #[test]
    fn every_partition_has_exactly_one_owner() {
        let members = ["c1", "c2", "c3", "c4"];
        for count in 0..=13 {
            let parts: Vec<i32> = (0..count).collect();
            let mut owned: Vec<i32> = all(&parts, &members).concat();
            owned.sort_unstable();
            assert_eq!(owned, parts, "partition count {count}");
        }
    }
}
