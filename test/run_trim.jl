using JuliaC

# Build test/trim.jl with `juliac --trim=safe` and run the executable outside of any Julia package environment.
function (@main)(::Vector{String})::Cint
    root = dirname(@__DIR__)
    mktempdir() do build
        image = ImageRecipe(file = joinpath(@__DIR__, "trim.jl"), project = root,
            output_type = "--output-exe", trim_mode = "safe",
            julia_args = ["--startup-file=no", "--heap-size-hint=4G", "--experimental"])
        compile_products(image)
        link = LinkRecipe(image_recipe = image, outname = joinpath(build, "rosbags_trim"), rpath = "@bundle")
        link_products(link)
        bundle = joinpath(build, "bundle")
        bundle_products(BundleRecipe(link_recipe = link, output_dir = bundle))
        executable = joinpath(bundle, "bin", "rosbags_trim")
        bags = mkpath(joinpath(build, "bags"))
        diagnostics, output = IOBuffer(), IOBuffer()
        command = addenv(`$executable $bags`, "JULIA_LOAD_PATH" => "@stdlib", "JULIA_DEPOT_PATH" => joinpath(build, "empty-depot"))
        loader_log = joinpath(build, "ld_debug")
        Sys.islinux() && (command = addenv(command, "LD_DEBUG" => "libs", "LD_DEBUG_OUTPUT" => loader_log))
        ok = success(pipeline(command; stdout = output, stderr = diagnostics))
        text = String(take!(output))
        print(text)
        if !ok
            print(stderr, String(take!(diagnostics)))
            error("The trimmed executable failed.")
        end
        occursin("ROSBags trim test passed", text) || error("The checks of the trimmed executable did not run.")
        loader_messages = join(read(path, String) for path in readdir(build; join = true) if startswith(basename(path), "ld_debug."))
        occursin("libLLVM", loader_messages) && error("The trimmed executable loaded LLVM.")
        println("Size of the executable bundle: ", sum(filesize(joinpath(d, f)) for (d, _, fs) in walkdir(bundle) for f in fs), " bytes")
    end
    return 0
end
