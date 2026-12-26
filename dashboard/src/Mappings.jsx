import { useState } from "react";
import { post, usePolled } from "./api.js";

export function Proposal({ proposal, onDecide }) {
  const { report, spec } = proposal;
  const pending = proposal.status === "pending";
  return (
    <article className="card">
      <h3>
        #{proposal.id} {proposal.oem} <span className="tag">{proposal.status}</span>
      </h3>
      <p>
        Proposed by {proposal.provider}. Read {report.parsed} of {report.samples} samples.{" "}
        <strong className={report.passed ? "good" : "bad"}>
          {report.passed ? "Tests passed" : "Tests failed"}
        </strong>
      </p>
      <table>
        <thead>
          <tr><th>Canonical field</th><th>Source</th><th>Conversion</th></tr>
        </thead>
        <tbody>
          {Object.entries(spec.fields).map(([target, rule]) => (
            <tr key={target}>
              <td>{target}</td>
              <td>{rule.path}</td>
              <td>{[rule.unit, rule.time_format, rule.percent_of && `of ${rule.percent_of}`]
                .filter(Boolean).join(", ")}</td>
            </tr>
          ))}
        </tbody>
      </table>
      <ul>
        {report.checks.map((check) => (
          <li key={check.name} className={check.ok ? "good" : "bad"}>
            {check.ok ? "✓" : "✗"} {check.name}: {check.value} ({check.meaning})
          </li>
        ))}
        {Object.entries(report.errors).map(([message, count]) => (
          <li key={message} className="bad">{count} × {message}</li>
        ))}
      </ul>
      {report.example && (
        <details>
          <summary>Example converted event</summary>
          <pre>{JSON.stringify(report.example, null, 2)}</pre>
        </details>
      )}
      {pending && (
        <p>
          <button disabled={!report.passed} onClick={() => onDecide(proposal.id, "approve")}>
            Approve
          </button>{" "}
          <button onClick={() => onDecide(proposal.id, "reject")}>Reject</button>
        </p>
      )}
    </article>
  );
}

export default function Mappings() {
  const [quarantine, reloadQuarantine] = usePolled("/api/quarantine");
  const [proposals, reloadProposals] = usePolled("/api/proposals");
  const [message, setMessage] = useState("");

  async function act(path) {
    setMessage("Working…");
    try {
      await post(path);
      setMessage("");
    } catch (error) {
      setMessage(error.message);
    }
    reloadQuarantine();
    reloadProposals();
  }

  return (
    <div className="page">
      {message && <p role="status">{message}</p>}
      <h2>Quarantine</h2>
      {quarantine?.length === 0 && <p>Nothing has been quarantined.</p>}
      {quarantine?.map((row) => (
        <article className="card" key={row.oem}>
          <h3>{row.oem}</h3>
          <p>{row.pending} waiting, {row.replayed} replayed</p>
          {row.samples.length > 0 && (
            <>
              <p className="bad">{row.samples[0].reason}</p>
              <pre>{row.samples.map((s) => s.payload).join("\n")}</pre>
              <button onClick={() => act(`/api/quarantine/${encodeURIComponent(row.oem)}/propose`)}>
                Propose a mapping
              </button>
            </>
          )}
        </article>
      ))}
      <h2>Proposals</h2>
      {proposals?.length === 0 && <p>No proposals yet.</p>}
      {proposals?.map((proposal) => (
        <Proposal
          key={proposal.id}
          proposal={proposal}
          onDecide={(id, action) => act(`/api/proposals/${id}/${action}`)}
        />
      ))}
    </div>
  );
}
