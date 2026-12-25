//! One spelling per kind of join.
use super::{Analysis, JoinOperator, Result, invalid};

impl Analysis<'_> {
    pub(super) fn normalized(&mut self, join: JoinOperator) -> Result<JoinOperator> {
        use JoinOperator::{CrossJoin, FullOuter, Inner, Join, Left, LeftOuter, Right, RightOuter};
        let join = match join {
            Inner(c) | Join(c) => return Ok(Inner(c)),
            Left(c) | LeftOuter(c) => return Ok(LeftOuter(c)),
            Right(c) | RightOuter(c) => RightOuter(c),
            FullOuter(c) => FullOuter(c),
            CrossJoin(c) => CrossJoin(c),
            _ => return Err(invalid("unsupported SQL view join")),
        };
        self.global = true;
        Ok(join)
    }
}
