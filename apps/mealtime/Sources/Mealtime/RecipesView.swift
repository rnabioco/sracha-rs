import SwiftUI
import SwiftData

struct RecipesView: View {
    @Environment(\.modelContext) private var context
    @Query(sort: \Recipe.name) private var recipes: [Recipe]
    @State private var selection: Recipe?

    var body: some View {
        HSplitView {
            List(recipes, selection: $selection) { r in
                VStack(alignment: .leading) {
                    Text(r.name.isEmpty ? "Untitled" : r.name)
                    Text("\(r.prepMinutes) min · \(r.ingredientList.count) ingredients")
                        .font(.caption).foregroundStyle(.secondary)
                }
                .tag(r)
            }
            .frame(minWidth: 220, idealWidth: 260, maxWidth: 340)

            Group {
                if let selection {
                    RecipeEditor(recipe: selection)
                } else {
                    ContentUnavailableView("Select a recipe", systemImage: "fork.knife")
                }
            }
            .frame(minWidth: 380, maxWidth: .infinity)
        }
        .toolbar {
            ToolbarItemGroup {
                Button {
                    let r = Recipe(name: "New recipe")
                    context.insert(r)
                    selection = r
                } label: { Label("Add recipe", systemImage: "plus") }
                Button {
                    if let s = selection { selection = nil; context.delete(s) }
                } label: { Label("Delete recipe", systemImage: "trash") }
                .disabled(selection == nil)
            }
        }
    }
}

struct RecipeEditor: View {
    @Bindable var recipe: Recipe

    var body: some View {
        Form {
            TextField("Name", text: $recipe.name)
            Stepper("Prep time: \(recipe.prepMinutes) min", value: $recipe.prepMinutes, in: 0...480, step: 5)
            Section("Ingredients (one per line)") {
                TextEditor(text: $recipe.ingredients)
                    .font(.body.monospaced())
                    .frame(minHeight: 140)
            }
            Section("Notes") {
                TextEditor(text: $recipe.notes).frame(minHeight: 100)
            }
        }
        .formStyle(.grouped)
    }
}
