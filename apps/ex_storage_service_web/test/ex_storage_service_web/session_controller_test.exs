defmodule ExStorageServiceWeb.SessionControllerTest do
  use ExStorageServiceWeb.ConnCase

  import Phoenix.LiveViewTest

  @admin_user "admin"
  @admin_password "admin"

  describe "GET /login" do
    test "renders the login page", %{conn: conn} do
      conn = get(conn, "/login")
      assert html_response(conn, 200) =~ "Admin Login"
    end
  end

  describe "POST /login" do
    test "with correct credentials redirects to /dashboard", %{conn: conn} do
      conn =
        post(conn, "/login", %{
          "username" => @admin_user,
          "password" => @admin_password
        })

      assert redirected_to(conn, 302) == "/dashboard"
    end

    test "with wrong password re-renders login with error", %{conn: conn} do
      conn =
        post(conn, "/login", %{
          "username" => @admin_user,
          "password" => "wrong_password"
        })

      response = html_response(conn, 200)
      assert response =~ "Invalid username or password"
    end

    test "with wrong username re-renders login with error", %{conn: conn} do
      conn =
        post(conn, "/login", %{
          "username" => "not_admin",
          "password" => @admin_password
        })

      response = html_response(conn, 200)
      assert response =~ "Invalid username or password"
    end
  end

  describe "protected routes without auth" do
    test "GET /dashboard redirects to /login", %{conn: conn} do
      conn = get(conn, "/dashboard")
      assert redirected_to(conn, 302) =~ "/login"
    end

    test "GET /users redirects to /login", %{conn: conn} do
      conn = get(conn, "/users")
      assert redirected_to(conn, 302) =~ "/login"
    end

    test "GET /policies redirects to /login", %{conn: conn} do
      conn = get(conn, "/policies")
      assert redirected_to(conn, 302) =~ "/login"
    end

    test "GET /buckets redirects to /login", %{conn: conn} do
      conn = get(conn, "/buckets")
      assert redirected_to(conn, 302) =~ "/login"
    end

    test "GET /audit redirects to /login", %{conn: conn} do
      conn = get(conn, "/audit")
      assert redirected_to(conn, 302) =~ "/login"
    end
  end

  describe "missing routes" do
    test "render a 404 page", %{conn: conn} do
      conn = get(conn, "/assets/css/missing.css")

      assert html_response(conn, 404) == "Not Found"
    end
  end

  describe "admin layout theme switcher" do
    test "keeps admin navigation only in the left menu", %{conn: conn} do
      conn =
        post(conn, "/login", %{
          "username" => @admin_user,
          "password" => @admin_password
        })
        |> recycle()

      {:ok, _view, html} = live(conn, "/dashboard")

      assert html =~ ~s(aria-label="Admin navigation")
      refute html =~ ~s(aria-label="Main navigation")
      refute html =~ ~s(aria-label="Mobile admin navigation")
    end

    test "handles theme changes from the shared layout", %{conn: conn} do
      conn =
        post(conn, "/login", %{
          "username" => @admin_user,
          "password" => @admin_password
        })
        |> recycle()

      {:ok, view, _html} = live(conn, "/dashboard")

      assert render_hook(view, "theme_changed", %{"theme" => "moonlight"}) =~
               "Storage Dashboard"
    end
  end

  test "the app bar and dashboard render decorative DuskMoon icons", %{conn: conn} do
    conn =
      conn
      |> post("/login", %{"username" => @admin_user, "password" => @admin_password})
      |> recycle()

    {:ok, view, _html} = live(conn, "/dashboard")

    assert has_element?(view, ".ess-appbar svg[data-icon='ui:database'][aria-hidden='true']")

    for icon <- ~w(bucket package hard-drive) do
      assert has_element?(view, "main svg[data-icon='ui:#{icon}'][aria-hidden='true']")
    end

    refute has_element?(view, "[data-icon-missing], [data-icon-provider^='legacy-']")
  end

  describe "DELETE /logout" do
    test "clears session and redirects to /login", %{conn: conn} do
      # Log in first
      conn =
        post(conn, "/login", %{
          "username" => @admin_user,
          "password" => @admin_password
        })

      # Logout
      conn =
        conn
        |> recycle()
        |> delete("/logout")

      assert redirected_to(conn, 302) =~ "/login"

      # Verify session is cleared
      conn =
        conn
        |> recycle()
        |> get("/dashboard")

      assert redirected_to(conn, 302) =~ "/login"
    end
  end
end
