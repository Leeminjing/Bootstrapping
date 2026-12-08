package main

import (
	"bootstrapping/internal/app"
	"bootstrapping/internal/bootapp"
)

func main() {
	app.Main(app.API, bootapp.Assemble)
}
