import SwiftUI
import SwiftData

struct GroceryView: View {
    @Environment(\.modelContext) private var context
    @Query private var slots: [MealSlot]
    @Query private var checks: [GroceryCheck]
    @State private var weekStart = Date().startOfWeek

    private struct Item: Identifiable {
        let name: String
        let count: Int
        var id: String { name }
    }

    private var weekSlots: [MealSlot] {
        let end = weekStart.adding(days: 7)
        return slots.filter { $0.day >= weekStart && $0.day < end }
    }

    private var items: [Item] {
        var counts: [String: Int] = [:]
        for slot in weekSlots {
            for ing in slot.recipe?.ingredientList ?? [] {
                counts[ing.lowercased(), default: 0] += 1
            }
        }
        return counts.map { Item(name: $0.key, count: $0.value) }.sorted { $0.name < $1.name }
    }

    private func check(for item: Item) -> GroceryCheck? {
        checks.first { $0.weekKey == weekStart.weekKey && $0.item == item.name }
    }

    private func toggle(_ item: Item) {
        if let c = check(for: item) { context.delete(c) }
        else { context.insert(GroceryCheck(weekKey: weekStart.weekKey, item: item.name)) }
    }

    var body: some View {
        VStack(spacing: 0) {
            HStack {
                Button { weekStart = weekStart.adding(days: -7) } label: { Image(systemName: "chevron.left") }
                Button("This week") { weekStart = Date().startOfWeek }
                Button { weekStart = weekStart.adding(days: 7) } label: { Image(systemName: "chevron.right") }
                Text("Groceries · week of \(weekStart.formatted(.dateTime.month(.abbreviated).day()))")
                    .font(.title2.bold()).padding(.leading, 8)
                Spacer()
            }
            .padding()
            Divider()
            if items.isEmpty {
                ContentUnavailableView("Nothing planned", systemImage: "cart",
                                       description: Text("Assign recipes to meals in the Week view and their ingredients appear here."))
            } else {
                List(items) { item in
                    Button { toggle(item) } label: {
                        HStack {
                            Image(systemName: check(for: item) != nil ? "checkmark.circle.fill" : "circle")
                                .foregroundStyle(check(for: item) != nil ? Color.green : .secondary)
                            Text(item.name.capitalized)
                                .strikethrough(check(for: item) != nil)
                                .foregroundStyle(check(for: item) != nil ? .secondary : .primary)
                            Spacer()
                            if item.count > 1 { Text("×\(item.count)").foregroundStyle(.secondary) }
                        }
                        .contentShape(Rectangle())
                    }
                    .buttonStyle(.plain)
                }
            }
        }
    }
}
