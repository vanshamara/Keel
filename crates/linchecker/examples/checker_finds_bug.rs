use linchecker::models::KvInput;
use linchecker::models::KvModel;
use linchecker::models::KvOutput;
use linchecker::render_failure_svg;
use linchecker::wgl_check;
use linchecker::HistoryOperation;
use linchecker::Verdict;

fn main() {
    let history = vec![
        HistoryOperation::returned(
            1,
            1,
            1,
            2,
            KvInput::Put {
                key: "counter".to_owned(),
                value: b"1".to_vec(),
            },
            KvOutput::PreviousValue { previous: None },
        ),
        HistoryOperation::returned(
            2,
            2,
            3,
            4,
            KvInput::Get {
                key: "counter".to_owned(),
            },
            KvOutput::Value { value: None },
        ),
    ];

    let verdict = wgl_check(&KvModel, &history).expect("checker should complete");
    assert_eq!(verdict, Verdict::NotLinearizable);

    println!("verdict: {verdict:?}");
    println!("{}", render_failure_svg(&history, verdict));
}
