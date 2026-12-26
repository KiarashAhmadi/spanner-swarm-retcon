// Package dashboard implements read-only Cloud Spanner queries backing the
// Retcon operator dashboard API. All reads execute inside strong read-only
// transactions (or immutable single-use MVCC timestamp reads for row diffs)
// with zero mutations, preserving invariants I6 and I12 and keeping schema/
// untouched.
package dashboard
