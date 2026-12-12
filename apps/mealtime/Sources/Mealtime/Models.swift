import Foundation
import SwiftData
import SwiftUI

enum BlockCategory: String, CaseIterable, Identifiable {
    case work = "Work", focus = "Focus", meeting = "Meeting", personal = "Personal", exercise = "Exercise", errand = "Errand"
    var id: String { rawValue }
    var color: Color {
        switch self {
        case .work: return .blue
        case .focus: return .indigo
        case .meeting: return .orange
        case .personal: return .green
        case .exercise: return .red
        case .errand: return .brown
        }
    }
}

enum MealKind: String, CaseIterable, Identifiable {
    case breakfast = "Breakfast", lunch = "Lunch", dinner = "Dinner"
    var id: String { rawValue }
    var symbol: String {
        switch self {
        case .breakfast: return "sunrise"
        case .lunch: return "sun.max"
        case .dinner: return "moon.stars"
        }
    }
}

@Model
final class TimeBlock {
    var title: String
    var start: Date
    var end: Date
    var category: String
    var notes: String

    init(title: String, start: Date, end: Date, category: BlockCategory = .work, notes: String = "") {
        self.title = title
        self.start = start
        self.end = end
        self.category = category.rawValue
        self.notes = notes
    }

    var categoryValue: BlockCategory { BlockCategory(rawValue: category) ?? .work }
    var duration: TimeInterval { max(0, end.timeIntervalSince(start)) }
}

@Model
final class Recipe {
    var name: String
    /// One ingredient per line.
    var ingredients: String
    var prepMinutes: Int
    var notes: String
    @Relationship(deleteRule: .nullify, inverse: \MealSlot.recipe) var slots: [MealSlot] = []

    init(name: String, ingredients: String = "", prepMinutes: Int = 30, notes: String = "") {
        self.name = name
        self.ingredients = ingredients
        self.prepMinutes = prepMinutes
        self.notes = notes
    }

    var ingredientList: [String] {
        ingredients
            .split(whereSeparator: \.isNewline)
            .map { $0.trimmingCharacters(in: .whitespaces) }
            .filter { !$0.isEmpty }
    }
}

@Model
final class MealSlot {
    var day: Date
    var kind: String
    var recipe: Recipe?

    init(day: Date, kind: MealKind) {
        self.day = day.startOfDay
        self.kind = kind.rawValue
    }
}

/// Records that a grocery item is ticked off for a given week.
@Model
final class GroceryCheck {
    var weekKey: String
    var item: String

    init(weekKey: String, item: String) {
        self.weekKey = weekKey
        self.item = item
    }
}

extension Date {
    var startOfDay: Date { Calendar.current.startOfDay(for: self) }
    var startOfWeek: Date {
        Calendar.current.dateInterval(of: .weekOfYear, for: self)?.start ?? startOfDay
    }
    func adding(days: Int) -> Date {
        Calendar.current.date(byAdding: .day, value: days, to: self) ?? self
    }
    var weekKey: String {
        let c = Calendar.current.dateComponents([.year, .month, .day], from: startOfWeek)
        return String(format: "%04d-%02d-%02d", c.year ?? 0, c.month ?? 0, c.day ?? 0)
    }
}

func formatDuration(_ seconds: TimeInterval) -> String {
    let minutes = Int(seconds / 60)
    let h = minutes / 60, m = minutes % 60
    if h == 0 { return "\(m)m" }
    return m == 0 ? "\(h)h" : "\(h)h \(m)m"
}
