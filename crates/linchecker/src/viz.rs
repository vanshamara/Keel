use std::collections::BTreeMap;
use std::fmt::Debug;

use crate::history::HistoryOperation;
use crate::history::OperationStatus;
use crate::Verdict;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TimelineEvent {
    pub operation_id: u64,
    pub client_id: u64,
    pub call_ts: u64,
    pub return_ts: Option<u64>,
}

pub fn timeline_events<I, O>(history: &[HistoryOperation<I, O>]) -> Vec<TimelineEvent> {
    history
        .iter()
        .map(|operation| TimelineEvent {
            operation_id: operation.id,
            client_id: operation.client_id,
            call_ts: operation.call_ts,
            return_ts: operation.return_ts,
        })
        .collect()
}

pub fn render_failure_svg<I, O>(history: &[HistoryOperation<I, O>], verdict: Verdict) -> String
where
    I: Debug,
    O: Debug,
{
    let lanes = client_lanes(history);
    let min_ts = history
        .iter()
        .map(|operation| operation.call_ts)
        .min()
        .unwrap_or(0);
    let max_ts = history
        .iter()
        .map(operation_end_ts)
        .max()
        .unwrap_or(min_ts + 1)
        .max(min_ts + 1);

    let width = 1000_u64;
    let left_margin = 160_u64;
    let right_margin = 32_u64;
    let top_margin = 74_u64;
    let lane_height = 58_u64;
    let height = top_margin + lane_height * lanes.len().max(1) as u64 + 36;
    let timeline_width = width - left_margin - right_margin;

    let mut svg = String::new();
    svg.push_str(&format!(
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{width}\" height=\"{height}\" viewBox=\"0 0 {width} {height}\">\n"
    ));
    svg.push_str("<rect width=\"100%\" height=\"100%\" fill=\"#ffffff\"/>\n");
    svg.push_str("<style>text{font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:13px}.title{font-size:18px;font-weight:700}.axis{stroke:#9ca3af;stroke-width:1}.op{stroke-width:8;stroke-linecap:round}.returned{stroke:#2563eb}.crashed{stroke:#f97316;stroke-dasharray:6 5}.notlinearizable{fill:#dc2626}.linearizable{fill:#15803d}.label{fill:#111827}.muted{fill:#6b7280}</style>\n");
    svg.push_str("<text class=\"title label\" x=\"24\" y=\"32\">Linearizability check</text>\n");
    svg.push_str(&format!(
        "<text class=\"{}\" x=\"24\" y=\"54\">{}</text>\n",
        verdict_class(&verdict),
        verdict_label(&verdict)
    ));
    svg.push_str(&format!(
        "<line class=\"axis\" x1=\"{left_margin}\" y1=\"{top_margin}\" x2=\"{}\" y2=\"{top_margin}\"/>\n",
        width - right_margin
    ));
    svg.push_str(&format!(
        "<text class=\"muted\" x=\"{left_margin}\" y=\"68\">t={min_ts}</text>\n"
    ));
    svg.push_str(&format!(
        "<text class=\"muted\" x=\"{}\" y=\"68\" text-anchor=\"end\">t={max_ts}</text>\n",
        width - right_margin
    ));

    for (client_id, lane_index) in &lanes {
        let y = top_margin + lane_height * (*lane_index as u64 + 1);
        svg.push_str(&format!(
            "<text class=\"label\" x=\"24\" y=\"{}\">client {client_id}</text>\n",
            y + 4
        ));
        svg.push_str(&format!(
            "<line class=\"axis\" x1=\"{left_margin}\" y1=\"{y}\" x2=\"{}\" y2=\"{y}\" opacity=\"0.25\"/>\n",
            width - right_margin
        ));
    }

    for operation in history {
        let lane_index = lanes
            .get(&operation.client_id)
            .copied()
            .expect("client lane should exist");
        let y = top_margin + lane_height * (lane_index as u64 + 1);
        let start_x = position_for_ts(
            operation.call_ts,
            min_ts,
            max_ts,
            left_margin,
            timeline_width,
        );
        let end_x = position_for_ts(
            operation_end_ts(operation),
            min_ts,
            max_ts,
            left_margin,
            timeline_width,
        )
        .max(start_x + 1);
        let class_name = match operation.status {
            OperationStatus::Returned { .. } => "op returned",
            OperationStatus::Crashed => "op crashed",
        };

        svg.push_str(&format!(
            "<line class=\"{class_name}\" x1=\"{start_x}\" y1=\"{y}\" x2=\"{end_x}\" y2=\"{y}\"/>\n"
        ));
        svg.push_str(&format!(
            "<circle cx=\"{start_x}\" cy=\"{y}\" r=\"4\" fill=\"#111827\"/>\n"
        ));
        svg.push_str(&format!(
            "<circle cx=\"{end_x}\" cy=\"{y}\" r=\"4\" fill=\"{}\"/>\n",
            operation_end_color(operation)
        ));
        svg.push_str(&format!(
            "<text class=\"label\" x=\"{}\" y=\"{}\">{}</text>\n",
            start_x,
            y - 14,
            xml_escape(&operation_label(operation))
        ));
    }

    svg.push_str("</svg>\n");
    svg
}

fn client_lanes<I, O>(history: &[HistoryOperation<I, O>]) -> BTreeMap<u64, usize> {
    let mut lanes = BTreeMap::new();

    for operation in history {
        let next_lane = lanes.len();
        lanes.entry(operation.client_id).or_insert(next_lane);
    }

    lanes
}

fn operation_end_ts<I, O>(operation: &HistoryOperation<I, O>) -> u64 {
    operation.return_ts.unwrap_or(operation.call_ts + 1)
}

fn position_for_ts(
    ts: u64,
    min_ts: u64,
    max_ts: u64,
    left_margin: u64,
    timeline_width: u64,
) -> u64 {
    let range = (max_ts - min_ts).max(1);
    let offset = ts.saturating_sub(min_ts);
    left_margin + timeline_width * offset / range
}

fn operation_end_color<I, O>(operation: &HistoryOperation<I, O>) -> &'static str {
    match operation.status {
        OperationStatus::Returned { .. } => "#2563eb",
        OperationStatus::Crashed => "#f97316",
    }
}

fn operation_label<I, O>(operation: &HistoryOperation<I, O>) -> String
where
    I: Debug,
    O: Debug,
{
    match &operation.status {
        OperationStatus::Returned { output } => {
            format!("op {} {:?} -> {:?}", operation.id, operation.input, output)
        }
        OperationStatus::Crashed => {
            format!("op {} {:?} crashed", operation.id, operation.input)
        }
    }
}

fn verdict_class(verdict: &Verdict) -> &'static str {
    match verdict {
        Verdict::Linearizable => "linearizable",
        Verdict::NotLinearizable => "notlinearizable",
    }
}

fn verdict_label(verdict: &Verdict) -> &'static str {
    match verdict {
        Verdict::Linearizable => "linearizable",
        Verdict::NotLinearizable => "not linearizable",
    }
}

fn xml_escape(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::KvInput;
    use crate::models::KvOutput;

    #[test]
    fn renders_svg_for_failed_history() {
        let history = vec![
            HistoryOperation::returned(
                1,
                1,
                1,
                2,
                KvInput::Put {
                    key: "<bad&key>".to_owned(),
                    value: b"one".to_vec(),
                },
                KvOutput::PreviousValue { previous: None },
            ),
            HistoryOperation::returned(
                2,
                2,
                3,
                4,
                KvInput::Get {
                    key: "<bad&key>".to_owned(),
                },
                KvOutput::Value { value: None },
            ),
        ];

        let svg = render_failure_svg(&history, Verdict::NotLinearizable);

        assert!(svg.starts_with("<svg"));
        assert!(svg.contains("not linearizable"));
        assert!(svg.contains("&lt;bad&amp;key&gt;"));
        assert!(svg.contains("client 1"));
        assert!(svg.contains("client 2"));
    }

    #[test]
    fn renders_crashed_operations_with_crashed_label() {
        let history = vec![HistoryOperation::<KvInput, KvOutput>::crashed(
            9,
            3,
            10,
            KvInput::Delete {
                key: "k".to_owned(),
            },
        )];

        let svg = render_failure_svg(&history, Verdict::NotLinearizable);

        assert!(svg.contains("crashed"));
        assert!(svg.contains("client 3"));
    }
}
