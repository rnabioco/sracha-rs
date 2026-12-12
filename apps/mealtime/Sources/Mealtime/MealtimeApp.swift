import SwiftUI
import SwiftData
import AppKit

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_ notification: Notification) {
        NSApp.setActivationPolicy(.regular)
        NSApp.activate(ignoringOtherApps: true)
    }
    func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool { true }
}

@main
struct MealtimeApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) private var appDelegate

    var body: some Scene {
        WindowGroup("Mealtime") {
            ContentView()
                .frame(minWidth: 980, minHeight: 600)
        }
        .modelContainer(for: [TimeBlock.self, Recipe.self, MealSlot.self, GroceryCheck.self])
        .windowToolbarStyle(.unified)
    }
}
