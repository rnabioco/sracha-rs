# Mealtime

Native macOS (SwiftUI + SwiftData, macOS 14+) weekly time-block and meal planner.

- **Week**: 7-day view. Per day, pick breakfast/lunch/dinner from your recipes and add colour-coded time blocks (overlaps are flagged, daily scheduled total shown).
- **Recipes**: name, prep time, ingredients (one per line), notes.
- **Groceries**: ingredients for the week's planned meals, merged and counted, with per-week tick-off.

Data is stored locally via SwiftData.

## Build / run (on a Mac with Xcode 15+ or the Swift 5.9+ toolchain)

    cd apps/mealtime
    scripts/bundle.sh && open build/Mealtime.app

or open `Package.swift` in Xcode and run the `Mealtime` scheme.
