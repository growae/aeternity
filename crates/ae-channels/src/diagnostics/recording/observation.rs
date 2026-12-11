use crate::codec::Error;
use serde_json::Value;

fn subtract(left: &mut usize, bytes: usize) -> Result<(), Error> {
    *left = left.checked_sub(bytes).ok_or(Error::ResourceLimit)?;
    Ok(())
}
fn base(component: &str, event: &str, budget: usize) -> Result<usize, Error> {
    if component.len() > 64 || event.len() > 64 {
        return Err(Error::ResourceLimit);
    }
    budget.checked_sub(256).ok_or(Error::ResourceLimit)
}
pub(super) fn text_bytes(
    component: &str,
    event: &str,
    text: &str,
    budget: usize,
) -> Result<usize, Error> {
    let mut left = base(component, event, budget)?;
    subtract(&mut left, 128)?;
    subtract(&mut left, text.len())?;
    Ok(budget - left)
}
pub(super) fn bytes(
    component: &str,
    event: &str,
    value: &Value,
    budget: usize,
) -> Result<usize, Error> {
    fn visit(value: &Value, left: &mut usize, depth: usize) -> Result<(), Error> {
        if depth > 64 {
            return Err(Error::ResourceLimit);
        }
        // Charge tree/container/key ownership before cloning any logical field.
        subtract(left, 128)?;
        match value {
            Value::String(s) => subtract(left, s.len())?,
            Value::Number(n) => subtract(left, n.as_str().len())?,
            Value::Array(values) => {
                for value in values {
                    visit(value, left, depth + 1)?;
                }
            }
            Value::Object(values) => {
                for (key, value) in values {
                    subtract(left, 64)?;
                    subtract(left, key.len())?;
                    visit(value, left, depth + 1)?;
                }
            }
            Value::Null | Value::Bool(_) => (),
        }
        Ok(())
    }
    let mut left = base(component, event, budget)?;
    visit(value, &mut left, 0)?;
    Ok(budget - left)
}
