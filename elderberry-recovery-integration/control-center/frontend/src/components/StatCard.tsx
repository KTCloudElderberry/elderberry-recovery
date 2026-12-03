export default function StatCard({
  label,
  value,
  description,
  icon,
  color,
}: {
  label: string
  value: string
  description: string
  icon: string
  color: string
}) {
  return (
    <div className="stat-card">
      <div className="stat-card-top">
        <span className="stat-label">{label}</span>
        <span className={`stat-icon ${color}`}>{icon}</span>
      </div>
      <div className="stat-value">{value}</div>
      <div className="stat-description">{description}</div>
    </div>
  )
}
