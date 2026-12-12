import SwiftUI
import SwiftData

struct BlockEdit: Identifiable {
    let id = UUID()
    let block: TimeBlock?
    let day: Date
}

struct WeekView: View {
    @Query(sort: \TimeBlock.start) private var blocks: [TimeBlock]
    @Query private var slots: [MealSlot]
    @Query(sort: \Recipe.name) private var recipes: [Recipe]
    @State private var weekStart = Date().startOfWeek
    @State private var edit: BlockEdit?

    var body: some View {
        VStack(spacing: 0) {
            HStack {
                Button { weekStart = weekStart.adding(days: -7) } label: { Image(systemName: "chevron.left") }
                Button("Today") { weekStart = Date().startOfWeek }
                Button { weekStart = weekStart.adding(days: 7) } label: { Image(systemName: "chevron.right") }
                Text(weekStart.formatted(.dateTime.month(.wide).day().year()) + " – " +
                     weekStart.adding(days: 6).formatted(.dateTime.month(.abbreviated).day()))
                    .font(.title2.bold())
                    .padding(.leading, 8)
                Spacer()
            }
            .padding()
            Divider()
            ScrollView {
                HStack(alignment: .top, spacing: 10) {
                    ForEach(0..<7, id: \.self) { i in
                        DayColumn(day: weekStart.adding(days: i),
                                  blocks: blocks, slots: slots, recipes: recipes,
                                  onEdit: { edit = $0 })
                    }
                }
                .padding()
            }
        }
        .sheet(item: $edit) { e in
            BlockEditor(block: e.block, day: e.day)
        }
    }
}

struct DayColumn: View {
    @Environment(\.modelContext) private var context
    let day: Date
    let blocks: [TimeBlock]
    let slots: [MealSlot]
    let recipes: [Recipe]
    let onEdit: (BlockEdit) -> Void

    private var isToday: Bool { Calendar.current.isDateInToday(day) }
    private var dayBlocks: [TimeBlock] {
        blocks.filter { Calendar.current.isDate($0.start, inSameDayAs: day) }
    }
    private func overlaps(_ b: TimeBlock) -> Bool {
        dayBlocks.contains { $0 !== b && $0.start < b.end && b.start < $0.end }
    }
    private func slot(_ kind: MealKind) -> MealSlot? {
        slots.first { $0.kind == kind.rawValue && Calendar.current.isDate($0.day, inSameDayAs: day) }
    }

    private func binding(for kind: MealKind) -> Binding<PersistentIdentifier?> {
        Binding(
            get: { slot(kind)?.recipe?.persistentModelID },
            set: { newID in
                let recipe = recipes.first { $0.persistentModelID == newID }
                if let existing = slot(kind) {
                    if let recipe { existing.recipe = recipe } else { context.delete(existing) }
                } else if let recipe {
                    let s = MealSlot(day: day, kind: kind)
                    context.insert(s)
                    s.recipe = recipe
                }
            }
        )
    }

    var body: some View {
        VStack(alignment: .leading, spacing: 8) {
            VStack(alignment: .leading, spacing: 0) {
                Text(day.formatted(.dateTime.weekday(.wide)))
                    .font(.headline)
                    .foregroundStyle(isToday ? Color.accentColor : .primary)
                Text(day.formatted(.dateTime.month(.abbreviated).day()))
                    .font(.caption).foregroundStyle(.secondary)
            }

            GroupBox {
                VStack(alignment: .leading, spacing: 4) {
                    ForEach(MealKind.allCases) { kind in
                        HStack(spacing: 4) {
                            Image(systemName: kind.symbol).frame(width: 16).foregroundStyle(.secondary)
                            Picker(kind.rawValue, selection: binding(for: kind)) {
                                Text("—").tag(PersistentIdentifier?.none)
                                ForEach(recipes) { r in
                                    Text(r.name).tag(Optional(r.persistentModelID))
                                }
                            }
                            .labelsHidden()
                        }
                    }
                }
            }

            HStack {
                Text("Schedule").font(.subheadline.bold())
                Spacer()
                Text(formatDuration(dayBlocks.reduce(0) { $0 + $1.duration }))
                    .font(.caption).foregroundStyle(.secondary)
                Button { onEdit(BlockEdit(block: nil, day: day)) } label: { Image(systemName: "plus.circle") }
                    .buttonStyle(.borderless)
            }

            ForEach(dayBlocks) { b in
                Button { onEdit(BlockEdit(block: b, day: day)) } label: {
                    VStack(alignment: .leading, spacing: 2) {
                        HStack {
                            Text(b.title).font(.callout.weight(.medium)).lineLimit(2)
                            if overlaps(b) {
                                Image(systemName: "exclamationmark.triangle.fill")
                                    .foregroundStyle(.yellow).help("Overlaps another block")
                            }
                        }
                        Text("\(b.start.formatted(date: .omitted, time: .shortened)) – \(b.end.formatted(date: .omitted, time: .shortened))")
                            .font(.caption).foregroundStyle(.secondary)
                    }
                    .frame(maxWidth: .infinity, alignment: .leading)
                    .padding(6)
                    .background(b.categoryValue.color.opacity(0.18), in: RoundedRectangle(cornerRadius: 6))
                    .overlay(alignment: .leading) {
                        Rectangle().fill(b.categoryValue.color).frame(width: 3).clipShape(RoundedRectangle(cornerRadius: 2))
                    }
                }
                .buttonStyle(.plain)
            }
            Spacer(minLength: 0)
        }
        .padding(8)
        .frame(minWidth: 130, maxWidth: .infinity, alignment: .topLeading)
        .background(isToday ? Color.accentColor.opacity(0.06) : Color.clear, in: RoundedRectangle(cornerRadius: 8))
    }
}

struct BlockEditor: View {
    @Environment(\.modelContext) private var context
    @Environment(\.dismiss) private var dismiss
    let block: TimeBlock?
    let day: Date

    @State private var title = ""
    @State private var start = Date()
    @State private var end = Date()
    @State private var category = BlockCategory.work
    @State private var notes = ""

    var body: some View {
        VStack(alignment: .leading, spacing: 12) {
            Text(block == nil ? "New time block" : "Edit time block").font(.title3.bold())
            Form {
                TextField("Title", text: $title)
                DatePicker("Start", selection: $start)
                DatePicker("End", selection: $end)
                Picker("Category", selection: $category) {
                    ForEach(BlockCategory.allCases) { Text($0.rawValue).tag($0) }
                }
                TextField("Notes", text: $notes, axis: .vertical).lineLimit(2...5)
            }
            if end <= start {
                Text("End must be after start.").foregroundStyle(.red).font(.caption)
            }
            HStack {
                if let block {
                    Button("Delete", role: .destructive) { context.delete(block); dismiss() }
                }
                Spacer()
                Button("Cancel") { dismiss() }.keyboardShortcut(.cancelAction)
                Button("Save") { save() }
                    .keyboardShortcut(.defaultAction)
                    .disabled(title.trimmingCharacters(in: .whitespaces).isEmpty || end <= start)
            }
        }
        .padding()
        .frame(width: 420)
        .onAppear {
            if let block {
                title = block.title; start = block.start; end = block.end
                category = block.categoryValue; notes = block.notes
            } else {
                let cal = Calendar.current
                start = cal.date(bySettingHour: 9, minute: 0, second: 0, of: day) ?? day
                end = start.addingTimeInterval(3600)
            }
        }
    }

    private func save() {
        let t = title.trimmingCharacters(in: .whitespaces)
        if let block {
            block.title = t; block.start = start; block.end = end
            block.category = category.rawValue; block.notes = notes
        } else {
            context.insert(TimeBlock(title: t, start: start, end: end, category: category, notes: notes))
        }
        dismiss()
    }
}
