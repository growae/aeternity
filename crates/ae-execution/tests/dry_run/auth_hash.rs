use super::*;
use ae_codec::{
    api::{self, ApiType},
    sophia::SophiaCode,
};
use ae_vm_fate::{
    code::{Code, Instruction, Operand},
    encoding,
    opcodes::Opcode,
    types::Type,
    value::Value,
};

#[test]
fn call_request_hash_without_transaction_reaches_fate() {
    let row = REQUEST_EXECUTION["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["name"] == "call_success" && r["protocol"] == 6)
        .unwrap();
    let mut state = trees(row);
    let mut contract = state.contracts.record(small(2).0).unwrap().unwrap();
    let ae_state::contracts::Code::Inline(raw) = &mut contract.code else {
        panic!()
    };
    let mut compiled = SophiaCode::decode(raw).unwrap();
    let mut code = Code::decode(&compiled.byte_code, Default::default()).unwrap();
    let fun = code.functions.get_mut(&vec![0, 0, 0, 1]).unwrap();
    fun.returns = Type::Variant(vec![
        Type::Tuple(vec![]),
        Type::Tuple(vec![Type::Bytes(Some(32u32.into()))]),
    ]);
    fun.blocks = [(
        0,
        vec![
            Instruction {
                opcode: Opcode::AuthTxHash,
                operands: vec![Operand::Stack],
            },
            Instruction {
                opcode: Opcode::Return,
                operands: vec![],
            },
        ],
    )]
    .into();
    compiled.byte_code = code.encode(Default::default()).unwrap();
    *raw = compiled.encode().unwrap();
    state
        .contracts
        .enter(&contract, &Default::default())
        .unwrap();
    for hash in [None, Some([0; 32]), Some([37; 32])] {
        let mut request = row["inputs"][0]["request"].clone();
        if let Some(h) = hash {
            request["context"]["tx_hash"] = json!(api::encode(ApiType::TxHash, &h));
        }
        let out = configured(&REQUEST_EXECUTION["profile"], |cfg| {
            dry::setup(
                state.clone(),
                &Context::transaction(50, Protocol::Ceres),
                &funding(),
                &Default::default(),
            )
            .unwrap()
            .requests(
                cfg,
                vec![dry::prepare::Input::CallRequest(&request)],
                Default::default(),
                Default::default(),
            )
            .unwrap()
        });
        assert!(out.context.ga_transaction.is_none());
        assert_eq!(out.context.ga_transaction_hash.map(|h| h.0), hash);
        let call = out.results[0]
            .result
            .as_ref()
            .unwrap()
            .call
            .as_ref()
            .unwrap();
        assert_eq!(call.return_type, ae_state::calls::ReturnType::Ok);
        let value = encoding::decode(&call.return_value, Default::default()).unwrap();
        assert_eq!(
            value,
            Value::Variant {
                arities: vec![0.into(), 1.into()],
                tag: usize::from(hash.is_some()),
                values: hash.into_iter().map(|h| Value::Bytes(h.to_vec())).collect(),
            }
        );
    }
}
