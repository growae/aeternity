// Private cursor storage. Public Cursor/Frame layouts and borrowed stepping stay unchanged.
use super::*;
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};

pub(super) trait FrameStorage: Clone {
    fn iter(&self) -> impl Iterator<Item = &Frame>;
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn budget(&self, limits: Limits) -> Result<Limits, DataError>;
    fn push_frame(&mut self, frame: Frame, limits: &mut Limits) -> Result<(), DataError>;
    fn pop_frame(&mut self, limits: &mut Limits) -> Result<Option<Frame>, DataError>;
}
impl FrameStorage for Vec<Frame> {
    fn iter(&self) -> impl Iterator<Item = &Frame> {
        self.as_slice().iter()
    }
    fn len(&self) -> usize {
        Vec::len(self)
    }
    fn budget(&self, mut limits: Limits) -> Result<Limits, DataError> {
        if self.len() > limits.max_depth {
            return Err(DataError::ResourceLimit);
        }
        for frame in self {
            limits = frame.budget(limits)?;
        }
        Ok(limits)
    }
    fn push_frame(&mut self, frame: Frame, _: &mut Limits) -> Result<(), DataError> {
        self.push(frame);
        Ok(())
    }
    fn pop_frame(&mut self, _: &mut Limits) -> Result<Option<Frame>, DataError> {
        Ok(self.pop())
    }
}

#[derive(Debug)]
struct FrozenLocal {
    frame: Frame,
    // A conservative certificate: lower depth allowances repeat the real walk.
    admitted_depth: usize,
}
#[derive(Debug, Clone)]
enum SharedFrame {
    Local(Arc<FrozenLocal>),
    Other(Frame),
}
impl SharedFrame {
    fn get(&self) -> &Frame {
        match self {
            Self::Local(f) => &f.frame,
            Self::Other(f) => f,
        }
    }
    fn into_frame(self, limits: &mut Limits) -> Result<Frame, DataError> {
        match self {
            Self::Other(frame) => Ok(frame),
            Self::Local(frame) => match Arc::try_unwrap(frame) {
                Ok(frame) => Ok(frame.frame),
                Err(frame) => {
                    // A retained entry/recovery owner requires an actual copy.
                    *limits = frame.frame.budget(*limits)?;
                    Ok(frame.frame.clone())
                }
            },
        }
    }
}
#[derive(Debug, Clone, Default)]
pub(super) struct SharedFrames(Vec<SharedFrame>);
impl SharedFrames {
    pub(super) fn from_frames(frames: Vec<Frame>, limits: &mut Limits) -> Result<Self, DataError> {
        if frames.len() > limits.max_depth {
            return Err(DataError::ResourceLimit);
        }
        let mut out = Self::default();
        for frame in frames {
            out.push_frame(frame, limits)?;
        }
        Ok(out)
    }
    pub(super) fn into_frames(self, limits: &mut Limits) -> Result<Vec<Frame>, DataError> {
        self.0
            .into_iter()
            .map(|frame| frame.into_frame(limits))
            .collect()
    }
}
impl FrameStorage for SharedFrames {
    fn iter(&self) -> impl Iterator<Item = &Frame> {
        self.0.iter().map(SharedFrame::get)
    }
    fn len(&self) -> usize {
        self.0.len()
    }
    fn budget(&self, mut limits: Limits) -> Result<Limits, DataError> {
        if self.len() > limits.max_depth {
            return Err(DataError::ResourceLimit);
        }
        for frame in &self.0 {
            match frame {
                SharedFrame::Local(frame) if limits.max_depth >= frame.admitted_depth => {
                    // Copy one immutable handle; no Value payload is walked or copied.
                    limits.max_nodes = limits
                        .max_nodes
                        .checked_sub(1)
                        .ok_or(DataError::ResourceLimit)?;
                }
                _ => limits = frame.get().budget(limits)?,
            }
        }
        Ok(limits)
    }
    fn push_frame(&mut self, frame: Frame, limits: &mut Limits) -> Result<(), DataError> {
        if matches!(frame, Frame::Local(_)) {
            let admitted_depth = limits.max_depth;
            // Validate the actual moved frame once before granting a certificate.
            *limits = frame.budget(*limits)?;
            self.0.push(SharedFrame::Local(Arc::new(FrozenLocal {
                frame,
                admitted_depth,
            })));
        } else {
            self.0.push(SharedFrame::Other(frame));
        }
        Ok(())
    }
    fn pop_frame(&mut self, limits: &mut Limits) -> Result<Option<Frame>, DataError> {
        self.0
            .pop()
            .map(|frame| frame.into_frame(limits))
            .transpose()
    }
}

#[derive(Debug, Clone)]
pub(super) struct WorkingCursor<F> {
    // frames is always empty here; the typed storage below owns every frame.
    fields: Cursor,
    pub(super) frames: F,
}
impl<F> Deref for WorkingCursor<F> {
    type Target = Cursor;
    fn deref(&self) -> &Cursor {
        &self.fields
    }
}
impl<F> DerefMut for WorkingCursor<F> {
    fn deref_mut(&mut self) -> &mut Cursor {
        &mut self.fields
    }
}
impl<F: FrameStorage> WorkingCursor<F> {
    pub(super) fn new(mut fields: Cursor, frames: F) -> Self {
        debug_assert!(fields.frames.is_empty());
        fields.frames.clear();
        Self { fields, frames }
    }
    pub(super) fn copy_fields(input: &Cursor, frames: F) -> Self {
        Self::new(
            Cursor {
                function: input.function.clone(),
                block: input.block.clone(),
                instruction: input.instruction,
                bindings: input.bindings.clone(),
                frames: vec![],
                call_value: input.call_value.clone(),
                returned: input.returned,
                debug: input.debug.clone(),
                suspended: input.suspended,
            },
            frames,
        )
    }
    pub(super) fn into_parts(self) -> (Cursor, F) {
        (self.fields, self.frames)
    }
    pub(super) fn reserved(&self) -> BigInt {
        self.frames
            .iter()
            .filter_map(|f| if let Frame::Gas(n) = f { Some(n) } else { None })
            .sum()
    }
}
impl WorkingCursor<Vec<Frame>> {
    pub(super) fn from_public(mut cursor: Cursor) -> Self {
        let frames = std::mem::take(&mut cursor.frames);
        Self::new(cursor, frames)
    }
    pub(super) fn into_public(self) -> Cursor {
        let (mut fields, frames) = self.into_parts();
        fields.frames = frames;
        fields
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn local() -> Frame {
        Frame::Local(Box::new(LocalFrame {
            function: Value::String(vec![0, 0, 0, 1]),
            bindings: Bindings::new(),
            return_block: Value::Integer(1.into()),
            stack: VecDeque::from([Value::Tuple(vec![
                Value::Tuple(vec![Value::String(vec![
                    7;
                    64
                ])]);
                8
            ])]),
            memory: Default::default(),
            call_value: 0.into(),
        }))
    }
    fn allowance(limits: Limits) -> (usize, usize, usize) {
        (limits.max_depth, limits.max_nodes, limits.max_bytes)
    }
    fn identity(frames: &SharedFrames) -> &Arc<FrozenLocal> {
        let SharedFrame::Local(frame) = &frames.0[0] else {
            panic!("expected frozen local frame")
        };
        frame
    }

    #[test]
    fn immutable_local_frames_share_payload_and_charge_real_restoration_copies() {
        let initial = Limits::default();
        let original = local();
        let expected = format!("{original:?}");
        let walked = original.budget(initial).unwrap();
        let mut remaining = initial;
        let frames = SharedFrames::from_frames(vec![original], &mut remaining).unwrap();
        assert_eq!(allowance(remaining), allowance(walked));
        let mut retained = frames.clone();
        assert!(Arc::ptr_eq(identity(&frames), identity(&retained)));
        assert_eq!(Arc::strong_count(identity(&frames)), 2);
        let handle = frames.budget(initial).unwrap();
        assert_eq!(handle.max_nodes, initial.max_nodes - 1);
        assert_eq!(handle.max_bytes, initial.max_bytes);
        assert!(walked.max_nodes < handle.max_nodes);
        let mut copied = initial;
        let restored = retained.pop_frame(&mut copied).unwrap().unwrap();
        assert_eq!(format!("{restored:?}"), expected);
        assert_eq!(allowance(copied), allowance(walked));
        assert_eq!(Arc::strong_count(identity(&frames)), 1);
        let mut moved = initial;
        let restored = frames.into_frames(&mut moved).unwrap();
        assert_eq!(format!("{:?}", restored[0]), expected);
        assert_eq!(allowance(moved), allowance(initial));
    }

    #[test]
    fn shared_local_reification_refuses_uncharged_copy_and_rechecks_smaller_depth() {
        // Conversion also admits externally constructed public frame vectors.
        // Reject excess stack depth before allocating the new frame container.
        let zero = Limits {
            max_depth: 0,
            max_nodes: 0,
            max_bytes: 0,
        };
        let mut empty_limits = zero;
        assert!(
            SharedFrames::from_frames(Vec::new(), &mut empty_limits)
                .unwrap()
                .is_empty()
        );
        assert_eq!(allowance(empty_limits), allowance(zero));
        let boundary = Limits {
            max_depth: 1,
            ..zero
        };
        let mut rejected = boundary;
        assert!(matches!(
            SharedFrames::from_frames(
                vec![Frame::Gas(0.into()), Frame::Gas(0.into())],
                &mut rejected,
            ),
            Err(DataError::ResourceLimit)
        ));
        assert_eq!(allowance(rejected), allowance(boundary));
        let mut admitted = boundary;
        let frames = SharedFrames::from_frames(vec![Frame::Gas(0.into())], &mut admitted).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(allowance(admitted), allowance(boundary));

        let initial = Limits {
            max_depth: 8,
            ..Limits::default()
        };
        let mut remaining = initial;
        let frames = SharedFrames::from_frames(vec![local()], &mut remaining).unwrap();
        let original = format!("{:?}", identity(&frames).frame);
        let mut no_nodes = Limits {
            max_nodes: 0,
            ..initial
        };
        assert!(matches!(
            frames.clone().into_frames(&mut no_nodes),
            Err(DataError::ResourceLimit)
        ));
        assert_eq!(no_nodes.max_nodes, 0);
        assert_eq!(format!("{:?}", identity(&frames).frame), original);
        assert_eq!(Arc::strong_count(identity(&frames)), 1);
        assert!(matches!(
            frames.budget(Limits {
                max_depth: 1,
                ..initial
            }),
            Err(DataError::ResourceLimit)
        ));
        let lower = Limits {
            max_depth: 4,
            ..initial
        };
        assert_eq!(
            allowance(frames.budget(lower).unwrap()),
            allowance(identity(&frames).frame.budget(lower).unwrap())
        );
        let borrowed = vec![local()];
        assert_eq!(
            allowance(borrowed.budget(initial).unwrap()),
            allowance(borrowed[0].budget(initial).unwrap())
        );
    }
}
