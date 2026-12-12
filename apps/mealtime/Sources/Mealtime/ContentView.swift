import SwiftUI
import SwiftData

enum AppSection: String, CaseIterable, Identifiable {
    case week = "Week", recipes = "Recipes", groceries = "Groceries"
    var id: String { rawValue }
    var symbol: String {
        switch self {
        case .week: return "calendar"
        case .recipes: return "fork.knife"
        case .groceries: return "cart"
        }
    }
}

struct ContentView: View {
    @Environment(\.modelContext) private var context
    @Query private var recipes: [Recipe]
    @State private var selection: AppSection? = .week

    var body: some View {
        NavigationSplitView {
            List(AppSection.allCases, selection: $selection) { section in
                Label(section.rawValue, systemImage: section.symbol).tag(section)
            }
            .navigationSplitViewColumnWidth(min: 150, ideal: 180, max: 220)
        } detail: {
            switch selection ?? .week {
            case .week: WeekView()
            case .recipes: RecipesView()
            case .groceries: GroceryView()
            }
        }
        .task { seedIfNeeded() }
    }

    private func seedIfNeeded() {
        guard recipes.isEmpty else { return }
        context.insert(Recipe(name: "Overnight oats", ingredients: "rolled oats\nmilk\nchia seeds\nberries", prepMinutes: 5))
        context.insert(Recipe(name: "Chicken stir-fry", ingredients: "chicken breast\nbroccoli\nsoy sauce\nrice\ngarlic", prepMinutes: 30))
        context.insert(Recipe(name: "Lentil soup", ingredients: "red lentils\nonion\ncarrots\ngarlic\nvegetable stock", prepMinutes: 40))
    }
}
