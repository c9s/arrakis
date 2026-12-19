import Link from "next/link";

export default function NotFound() {
  return (
    <main style={{ padding: 32 }}>
      <h1 style={{ fontSize: 16, margin: "0 0 8px" }}>No such dashboard</h1>
      <Link href="/">Back to the dashboards</Link>
    </main>
  );
}
