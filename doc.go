// Package bcn embeds Bazaar Compute Node (BCN) as an in-process Go library.
//
// Core packages in github.com/yuchanns/bazaar-compute-node carry zero SQL drivers,
// zero ORM dependencies, and zero file-logging side effects. Host applications
// inject their own logger, configuration source, database pool/router, compile-time
// embedded Lua plugins (via WithPluginFS), and custom Go-backed Lua host modules
// (via WithHostModule).
//
// Basic usage:
//
//	node, err := bcn.New(
//		bcn.WithHomeDir("/var/lib/my-app/bcn"),
//		bcn.WithLogger(slog.Default()),
//		bcn.WithConfigSource(myConfigSource),
//		bcn.WithDBSource(myDBSource),
//		bcn.WithPluginFS(embeddedPluginsFS),
//		bcn.WithHostModule("app.bus", myBusModule),
//	)
//	if err != nil {
//		return err
//	}
//	defer node.Close()
//	return node.Run(ctx)
package bcn
