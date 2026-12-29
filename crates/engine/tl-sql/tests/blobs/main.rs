//! Blob columns through SQL: stored descriptors and inline bytes keep their
//! logical type, row-level representation and native layout in every query.
mod bytes;
mod columns;
mod comparisons;
mod expressions;
mod records;
mod widening;
