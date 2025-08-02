import requests
import sqlite3
import time
import threading
import os
import logging
from typing import List, Dict, Any, Optional, Tuple

# --- Configuration ---
# Centralized configuration for easy management.
class Config:
    API_URL = "https://inventory-app-backend-48r7.onrender.com"
    DB_NAME = "local_cache.db"
    LOG_FILE = "inventory_cli.log"
    CACHE_TTL_SECONDS = 60  # Time-to-live for the product cache
    HEALTH_PING_INTERVAL_SECONDS = 30 # How often to check for connectivity

# --- Setup Logging ---
# Configure logging to file and console for better debugging and monitoring.
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(Config.LOG_FILE),
        logging.StreamHandler() # Also print logs to the console
    ]
)

# --- API Client ---
# Handles all communication with the remote server.
class ApiClient:
    """A client to interact with the inventory backend API."""
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})

    def check_health(self) -> bool:
        """Pings the health endpoint to check for server connectivity."""
        try:
            response = self.session.get(f"{self.base_url}/health", timeout=3)
            return response.status_code == 200
        except requests.exceptions.RequestException:
            return False

    def fetch_products(self, search_term: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        """Fetches products from the server, with an optional search term."""
        try:
            params = {}
            if search_term:
                params['search'] = search_term
            # Assuming the backend endpoint is /products
            response = self.session.get(f"{self.base_url}/products", params=params, timeout=5)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            logging.error(f"API Error: Could not fetch products. {e}")
            return None

    def add_product(self, name: str, stock: int, price: float) -> requests.Response:
        """Posts a new product to the server."""
        payload = {"name": name, "stock": stock, "price": price}
        return self.session.post(f"{self.base_url}/products", json=payload, timeout=5)

    def update_product(self, product_id: int, data: Dict[str, Any]) -> requests.Response:
        """Puts an update for an existing product to the server."""
        return self.session.put(f"{self.base_url}/products/{product_id}", json=data, timeout=5)

    def delete_product(self, product_id: int) -> requests.Response:
        """Deletes a product from the server."""
        return self.session.delete(f"{self.base_url}/products/{product_id}", timeout=5)

    def make_bulk_purchase(self, cart_items: List[Dict[str, Any]]) -> requests.Response:
        """Posts an entire cart to be processed in a single transaction."""
        payload = {"items": cart_items}
        return self.session.post(f"{self.base_url}/purchases/bulk", json=payload, timeout=10)
    
    def get_sales_report(self) -> Optional[List[Dict[str, Any]]]:
        """Fetches the sales history from the server."""
        try:
            response = self.session.get(f"{self.base_url}/reports/sales", timeout=5)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            logging.error(f"API Error: Could not fetch sales report. {e}")
            return None

# --- Database Manager ---
# Encapsulates all SQLite database operations.
class DatabaseManager:
    """Manages the local SQLite database for caching and offline storage."""
    def __init__(self, db_name: str):
        self.conn = sqlite3.connect(db_name, check_same_thread=False)
        self.cursor = self.conn.cursor()
        self._initialize_db()

    def _initialize_db(self):
        """Creates database tables if they don't already exist."""
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS products (
                id INTEGER PRIMARY KEY, name TEXT NOT NULL, stock INTEGER NOT NULL, price REAL NOT NULL
            )""")
        self.cursor.execute("""
            CREATE TABLE IF NOT EXISTS offline_purchases (
                id INTEGER PRIMARY KEY AUTOINCREMENT, product_id INTEGER NOT NULL, quantity INTEGER NOT NULL
            )""")
        self.conn.commit()

    def get_cached_products(self) -> List[Dict[str, Any]]:
        """Retrieves product list from the local cache."""
        self.cursor.execute("SELECT id, name, stock, price FROM products")
        rows = self.cursor.fetchall()
        return [{"id": r[0], "name": r[1], "stock": r[2], "price": r[3]} for r in rows]

    def update_product_cache(self, products: List[Dict[str, Any]]):
        """Clears and updates the local products table with fresh data."""
        with self.conn:
            self.cursor.execute("DELETE FROM products")
            if products:
                product_tuples = [(p['id'], p['name'], p['stock'], p['price']) for p in products]
                self.cursor.executemany("INSERT INTO products (id, name, stock, price) VALUES (?, ?, ?, ?)", product_tuples)

    def add_offline_purchase(self, product_id: int, quantity: int):
        """Saves a purchase to the offline log when the server is unreachable."""
        with self.conn:
            self.cursor.execute("INSERT INTO offline_purchases (product_id, quantity) VALUES (?, ?)", (product_id, quantity))

    def get_offline_purchases(self) -> List[Dict[str, Any]]:
        """Retrieves all pending offline purchases as a list of dicts."""
        self.cursor.execute("SELECT id, product_id, quantity FROM offline_purchases")
        rows = self.cursor.fetchall()
        return [{"internal_id": row[0], "product_id": row[1], "quantity": row[2]} for row in rows]

    def clear_offline_purchases(self, ids_to_delete: List[int]):
        """Deletes a list of purchases from the log after they have been successfully synced."""
        with self.conn:
            self.cursor.executemany("DELETE FROM offline_purchases WHERE id = ?", [(id,) for id in ids_to_delete])

    def close(self):
        """Closes the database connection."""
        self.conn.close()

# --- Core Service & Application State ---
class InventoryService:
    """The core application service that handles business logic."""
    def __init__(self, api_client: ApiClient, db_manager: DatabaseManager):
        self.api = api_client
        self.db = db_manager
        self.product_cache = {"timestamp": 0.0, "data": []}
        self.is_online = threading.Event()
        self.lock = threading.Lock()

    def start_background_tasks(self):
        """Initializes and starts background threads for health checks and syncing."""
        threading.Thread(target=self._health_and_sync_worker, daemon=True).start()

    def _health_and_sync_worker(self):
        """A worker that periodically checks server health and syncs offline data."""
        while True:
            if self.api.check_health():
                if not self.is_online.is_set():
                    self.is_online.set()
                    logging.info("Connection restored. Now online.")
                    self._sync_offline_purchases()
            else:
                if self.is_online.is_set():
                    self.is_online.clear()
                    logging.warning("Connection lost. Now offline.")
            time.sleep(Config.HEALTH_PING_INTERVAL_SECONDS)

    def _sync_offline_purchases(self):
        """Processes and syncs any purchases made while offline using the bulk endpoint."""
        with self.lock:
            offline_purchases = self.db.get_offline_purchases()
            if not offline_purchases:
                return

            logging.info(f"Syncing {len(offline_purchases)} offline purchases...")
            payload = [{"product_id": p["product_id"], "quantity": p["quantity"]} for p in offline_purchases]
            
            try:
                res = self.api.make_bulk_purchase(payload)
                if res.status_code == 201:
                    logging.info("Offline sync successful.")
                    ids_to_clear = [p['internal_id'] for p in offline_purchases]
                    self.db.clear_offline_purchases(ids_to_clear)
                else:
                    logging.error(f"Sync failed with status {res.status_code}: {res.text}. Will retry later.")
            except requests.exceptions.RequestException as e:
                logging.error(f"Sync failed due to network error: {e}. Will retry later.")

    def get_products(self, force_refresh: bool = False, search_term: Optional[str] = None) -> List[Dict[str, Any]]:
        """Fetches products, using cache, with optional search and refresh."""
        now = time.time()
        is_cache_valid = (now - self.product_cache["timestamp"]) < Config.CACHE_TTL_SECONDS
        
        if not force_refresh and is_cache_valid and not search_term and self.product_cache["data"]:
            return self.product_cache["data"]

        if self.is_online.is_set():
            logging.info(f"Fetching product data from server (search: '{search_term or 'None'}')...")
            products = self.api.fetch_products(search_term)
            if products is not None:
                if not search_term: # Only cache full, un-searched lists
                    self.product_cache = {"timestamp": now, "data": products}
                    self.db.update_product_cache(products)
                return products

        logging.warning("Using local cache (offline or API error).")
        return self.db.get_cached_products()

    def process_purchase(self, cart: List[Dict[str, Any]]) -> Tuple[bool, str]:
        """Processes an entire cart, either online or offline."""
        cart_payload = [{"product_id": item['product']['id'], "quantity": item['quantity']} for item in cart]
        if self.is_online.is_set():
            try:
                res = self.api.make_bulk_purchase(cart_payload)
                if res.status_code == 201:
                    self.optimistically_update_stock(cart)
                    return True, "✅ Purchase complete. All items processed successfully."
                else:
                    return False, f"❌ Error: {res.json().get('detail', 'Unknown server error')}"
            except requests.exceptions.RequestException as e:
                logging.error(f"Online purchase failed, saving offline: {e}")
                for item in cart:
                    self.db.add_offline_purchase(item['product']['id'], item['quantity'])
                return True, f"📦 {len(cart)} items saved offline for automatic syncing."
        else:
            for item in cart:
                self.db.add_offline_purchase(item['product']['id'], item['quantity'])
            return True, f"📦 {len(cart)} items saved offline for automatic syncing."

    def optimistically_update_stock(self, cart: List[Dict[str, Any]]):
        """Decrements stock in the local cache for a faster UI response."""
        product_map = {p['id']: p for p in self.product_cache['data']}
        for item in cart:
            pid = item['product']['id']
            if pid in product_map:
                product_map[pid]['stock'] -= item['quantity']

# --- User Interface ---
class Tui:
    """Manages the Text-based User Interface."""
    def __init__(self, service: InventoryService):
        self.service = service

    def _clear(self): os.system("cls" if os.name == "nt" else "clear")
    def _wait(self): input("\nPress ENTER to continue...")

    def _display_products(self, products: List[Dict[str, Any]]):
        print("{:<5} {:<25} {:<10} {:<10}".format("ID", "Name", "Stock", "Price"))
        print("-" * 55)
        if not products:
            print("No products found.")
        for p in products:
            print(f"{p['id']:<5} {p['name']:<25} {p['stock']:<10} ${p['price']:.2f}")
        print("-" * 55)

    def show_products_view(self):
        self._clear()
        print("📦 Available Products\n")
        search_term = input("Search by name (or press ENTER to show all): ").strip()
        products = self.service.get_products(search_term=search_term if search_term else None, force_refresh=True)
        self._display_products(products)
        self._wait()

    def add_product_view(self):
        self._clear(); print("➕ Add New Product\n")
        if not self.service.is_online.is_set():
            print("❌ Offline. Cannot add products right now."); self._wait(); return
        try:
            name = input("Name: ")
            stock = int(input("Stock: "))
            price = float(input("Price: "))
            if not name or stock < 0 or price < 0: raise ValueError("Invalid input.")
            res = self.service.api.add_product(name, stock, price)
            if res.status_code == 201:
                print("\n✅ Product added successfully.")
                self.service.get_products(force_refresh=True)
            else:
                print(f"\n❌ Error: {res.json().get('detail', 'Unknown error')}")
        except ValueError: print("\n❌ Invalid input. Stock must be an integer and price a number.")
        except requests.exceptions.RequestException: print("\n❌ Network error. Could not add product.")
        self._wait()

    def update_product_view(self):
        self._clear(); print("✏️ Update Product\n")
        if not self.service.is_online.is_set():
            print("❌ Offline. Cannot update products right now."); self._wait(); return
        try:
            pid = int(input("Enter Product ID to update: ").strip())
            products = self.service.get_products()
            product = next((p for p in products if p['id'] == pid), None)
            if not product: print("❌ Product not found."); self._wait(); return

            print(f"\nUpdating '{product['name']}'. Press ENTER to keep current value.")
            name = input(f"New Name [{product['name']}]: ") or product['name']
            stock_str = input(f"New Stock [{product['stock']}]: ")
            price_str = input(f"New Price [{product['price']}]: ")
            
            payload = {}
            if name != product['name']: payload['name'] = name
            if stock_str: payload['stock'] = int(stock_str)
            if price_str: payload['price'] = float(price_str)

            if not payload: print("\nNo changes made."); self._wait(); return

            res = self.service.api.update_product(pid, payload)
            if res.status_code == 200:
                print("\n✅ Product updated successfully.")
                self.service.get_products(force_refresh=True)
            else:
                print(f"\n❌ Error: {res.json().get('detail', 'Unknown error')}")
        except ValueError: print("\n❌ Invalid input.")
        except requests.exceptions.RequestException: print("\n❌ Network error.")
        self._wait()

    def delete_product_view(self):
        self._clear(); print("🗑️ Delete Product\n")
        if not self.service.is_online.is_set():
            print("❌ Offline. Cannot delete products right now."); self._wait(); return
        try:
            pid = int(input("Enter Product ID to delete: ").strip())
            if input(f"Are you sure you want to delete product {pid}? (y/n): ").lower() != 'y':
                print("🛑 Deletion cancelled."); self._wait(); return
            res = self.service.api.delete_product(pid)
            if res.status_code == 204:
                print("\n✅ Product deleted successfully.")
                self.service.get_products(force_refresh=True)
            else:
                print(f"\n❌ Error: {res.json().get('detail', 'Product not found or other error')}")
        except ValueError: print("\n❌ Invalid input. Product ID must be an integer.")
        except requests.exceptions.RequestException: print("\n❌ Network error.")
        self._wait()

    def make_purchase_view(self):
        self._clear(); print("🛒 Start New Bill\n")
        products = self.service.get_products(force_refresh=True)
        self._display_products(products)
        cart = []
        while True:
            pid_str = input("Enter Product ID (or press ENTER to finish): ").strip()
            if not pid_str: break
            try:
                pid = int(pid_str)
                product = next((p for p in products if p['id'] == pid), None)
                if not product: print("❌ Product not found."); continue
                qty = int(input(f"Enter Quantity for {product['name']}: ").strip())
                if qty <= 0: print("❌ Quantity must be positive."); continue
                if qty > product['stock']: print(f"❌ Not enough stock. Only {product['stock']} available."); continue
                cart.append({"product": product, "quantity": qty})
                print(f"✅ Added {qty} x {product['name']} to cart.")
            except ValueError: print("❌ Invalid input. Please enter numbers.")
        if not cart: print("\n🛑 Bill cancelled."); self._wait(); return
        
        self._clear(); print("🧾 Bill Summary:\n")
        total = sum(item['product']['price'] * item['quantity'] for item in cart)
        for item in cart:
            line_total = item['product']['price'] * item['quantity']
            print(f"{item['product']['name']:<25} x{item['quantity']:<3} -> ${line_total:.2f}")
        print("-" * 45); print(f"Total: ${total:.2f}\n")
        if input("Confirm purchase? (y/n): ").lower() != 'y':
            print("🛑 Purchase cancelled."); self._wait(); return
        
        success, message = self.service.process_purchase(cart)
        print(f"\n{message}")
        if success: self.service.get_products(force_refresh=True)
        self._wait()

    def show_sales_report_view(self):
        self._clear(); print("📈 Sales Report\n")
        if not self.service.is_online.is_set():
            print("❌ Offline. Cannot fetch sales report."); self._wait(); return
        
        report = self.service.api.get_sales_report()
        if report is None: print("Could not fetch report."); self._wait(); return
        
        print("{:<25} {:<10} {:<15} {:<20}".format("Product", "Quantity", "Total Price", "Date"))
        print("-" * 75)
        if not report: print("No sales recorded yet.")
        else:
            for sale in report:
                print(f"{sale['product_name']:<25} {sale['quantity']:<10} ${sale['total_price']:.2f}{'':<10} {sale['date']}")
        print("-" * 75)
        self._wait()

    def main_menu(self):
        menu_options = {
            "1": ("Show/Search Products", self.show_products_view),
            "2": ("Add Product", self.add_product_view),
            "3": ("Update Product", self.update_product_view),
            "4": ("Delete Product", self.delete_product_view),
            "5": ("Make Purchase", self.make_purchase_view),
            "6": ("View Sales Report", self.show_sales_report_view),
            "7": ("Exit", None)
        }
        while True:
            self._clear()
            online_status = "Online 🟢" if self.service.is_online.is_set() else "Offline 🔴"
            print("🎮 Inventory CLI Arcade - v3.0"); print(f"Status: {online_status}"); print("=" * 35)
            for key, (text, _) in menu_options.items(): print(f"{key}️⃣  {text}")
            print("=" * 35)
            choice = input("Choose an option: ")
            if choice == "7": break
            action = menu_options.get(choice)
            if action: action[1]()
            else: print("❌ Invalid choice."); time.sleep(1)
        self._clear(); print("👋 Goodbye!")

def main():
    api_client = ApiClient(Config.API_URL)
    db_manager = DatabaseManager(Config.DB_NAME)
    service = InventoryService(api_client, db_manager)
    tui = Tui(service)
    try:
        logging.info("Application starting...")
        service.start_background_tasks()
        tui.main_menu()
    except Exception as e:
        logging.critical(f"A critical error occurred: {e}", exc_info=True)
    finally:
        db_manager.close()
        logging.info("Application shut down.")

if __name__ == "__main__":
    main()
