// Command sre-harness-desktop is the desktop client for the SRE harness:
// a native window (Wails, system WebView) over the harness /api API.
package main

import (
	"embed"
	"io/fs"
	"log"
	"os"

	"github.com/wailsapp/wails/v2"
	"github.com/wailsapp/wails/v2/pkg/options"
	"github.com/wailsapp/wails/v2/pkg/options/assetserver"
	"github.com/wailsapp/wails/v2/pkg/options/linux"
	"github.com/wailsapp/wails/v2/pkg/options/mac"
)

// appIcon is the application icon (About panel, Linux window). The macOS
// bundle icon is built from the same file by build.sh.
//
//go:embed assets/appicon.png
var appIcon []byte

//go:embed frontend/bundle
var frontendAssets embed.FS

func main() {
	assets, err := fs.Sub(frontendAssets, "frontend/bundle")
	if err != nil {
		log.Fatal(err)
	}
	app := NewApp()
	if addr := os.Getenv("SRE_DESKTOP_PREVIEW"); addr != "" {
		log.Fatal(servePreview(addr, app, assets))
	}
	err = wails.Run(&options.App{
		Title:       "SRE Harness",
		Width:       1320,
		Height:      860,
		MinWidth:    960,
		MinHeight:   600,
		AssetServer: &assetserver.Options{Assets: assets},
		// Transparent so the macOS vibrancy behind the glass sidebar shows through.
		BackgroundColour: &options.RGBA{R: 250, G: 250, B: 250, A: 0},
		OnStartup:        app.startup,
		OnShutdown:       app.shutdown,
		Bind:             []interface{}{app},
		SingleInstanceLock: &options.SingleInstanceLock{
			UniqueId: "dev.sreharness.desktop",
			OnSecondInstanceLaunch: func(options.SecondInstanceData) {
				app.focusWindow()
			},
		},
		Mac: &mac.Options{
			TitleBar:             mac.TitleBarHiddenInset(),
			WindowIsTranslucent:  true,
			WebviewIsTransparent: true,
			About:                &mac.AboutInfo{Title: "SRE Harness", Message: "Desktop client for the SRE agent harness", Icon: appIcon},
		},
		Linux: &linux.Options{Icon: appIcon},
	})
	if err != nil {
		log.Fatal(err)
	}
}
